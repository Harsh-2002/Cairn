#!/usr/bin/env python3
"""Exercise the standalone CLI and MCP stdio against a disposable Cairn node."""

import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET


LATEST = "2026-07-28"
LEGACY = "2025-11-25"


def http(url, method="GET", data=None, headers=None):
    with urlopen(Request(url, data=data, headers=headers or {}, method=method), timeout=15) as response:
        return response.read()


@contextlib.contextmanager
def child(command, env, **streams):
    with subprocess.Popen(command, env=env, **streams) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


class Stdio:
    def __init__(self, process, modern):
        self.process = process
        self.sequence = 0
        self.meta = {
            "io.modelcontextprotocol/protocolVersion": LATEST,
            "io.modelcontextprotocol/clientCapabilities": {},
        } if modern else {}

    def send(self, method, params=None, notification=False, *, error_code=None):
        request = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            request["params"] = params
        if not notification:
            self.sequence += 1
            request["id"] = self.sequence
        self.process.stdin.write(json.dumps(request).encode() + b"\n")
        self.process.stdin.flush()
        if notification:
            return None
        assert select.select([self.process.stdout], [], [], 30)[0], f"{method}: reply timeout"
        line = self.process.stdout.readline(128 * 1024)
        assert line, f"{method}: MCP closed stdout"
        assert line.endswith(b"\n"), f"{method}: oversized or incomplete MCP reply"
        response = json.loads(line)
        assert response.get("jsonrpc") == "2.0", f"{method}: wrong JSON-RPC version"
        assert response.get("id") == self.sequence, f"{method}: wrong reply ID"
        if error_code is not None:
            assert "result" not in response, f"{method}: expected a JSON-RPC error"
            error = response.get("error", {})
            assert error.get("code") == error_code, f"{method}: wrong error code"
            return error
        assert "result" in response, f"{method}: JSON-RPC error {response.get('error', {}).get('code')}"
        return response["result"]

    def call(self, name, arguments, *, denied=False):
        result = self.send("tools/call", {"name": name, "arguments": arguments, "_meta": self.meta})
        if denied:
            assert result.get("isError"), f"{name}: made a call without the needed permission"
            assert result["content"] == [{"type": "text", "text": "Cairn returned HTTP 403"}]
            return None
        assert not result.get("isError"), f"{name}: tool failed"
        return result["structuredContent"]

    def tools(self):
        return {
            tool["name"]: tool
            for tool in self.send("tools/list", {"_meta": self.meta})["tools"]
        }

    def close(self):
        self.process.stdin.close()
        assert self.process.wait(timeout=5) == 0, "stdio process failed to exit after EOF"


def cli(binary, env, *arguments, expected=0):
    result = subprocess.run([binary, *arguments], env=env, capture_output=True, timeout=30)
    assert result.returncode == expected, f"{arguments[:3]}: unexpected exit code {result.returncode}"
    secret = env["CAIRN_SECRET_KEY"].encode()
    assert secret not in result.stdout and secret not in result.stderr, "CLI echoed its credential"
    return result.stdout, result.stderr


def exercise_cli(binary, env, directory, bucket, payload, client):
    cli(binary, env, "api", "request", "GET", "/overview")
    workspace = Path(directory)
    versioning = workspace / "versioning.xml"
    versioning.write_text(
        '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>'
    )
    path = "/" + bucket
    cli(binary, env, "s3", "request", "PUT", path + "?versioning", "--file", str(versioning))

    key = "cli-multipart"
    remote = f"{path}/{key}"
    initiated, _ = cli(binary, env, "s3", "request", "POST", remote + "?uploads")
    upload_id = ET.fromstring(initiated).findtext("{*}UploadId")
    assert upload_id
    query = "uploadId=" + quote(upload_id, safe="")
    parts = ET.Element("CompleteMultipartUpload")
    for number, data in enumerate((payload, b"multipart tail"), start=1):
        part_file = workspace / f"part-{number}"
        part_file.write_bytes(data)
        _, headers = cli(
            binary, env, "s3", "request", "PUT", f"{remote}?partNumber={number}&{query}",
            "--file", str(part_file), "--show-headers",
        )
        etag = next(line.split(b": ", 1)[1] for line in headers.splitlines() if line.startswith(b"etag:"))
        part = ET.SubElement(parts, "Part")
        ET.SubElement(part, "PartNumber").text = str(number)
        ET.SubElement(part, "ETag").text = json.loads(etag)
    complete = workspace / "complete.xml"
    complete.write_bytes(ET.tostring(parts))
    result, _ = cli(binary, env, "s3", "request", "POST", f"{remote}?{query}", "--file", str(complete))
    assert ET.fromstring(result).tag.split("}")[-1] == "CompleteMultipartUploadResult"

    result, _ = cli(binary, env, "object", "stat", bucket, key, "--json")
    current = json.loads(result)
    version = current["version_id"]
    assert current["size"] == len(payload) + len(b"multipart tail")
    replacement = workspace / "replacement"
    replacement.write_bytes(b"new")
    uploaded, _ = cli(
        binary, env, "object", "put", bucket, key, "--file", str(replacement),
        "--content-type", "text/plain", "--json",
    )
    result, _ = cli(binary, env, "object", "stat", bucket, key, "--json")
    newer = json.loads(result)
    assert newer["content_type"] == "text/plain"
    assert json.loads(uploaded)["version_id"] == newer["version_id"] != version
    marked, _ = cli(binary, env, "object", "delete", bucket, key, "--json")
    marker = json.loads(marked)
    assert marker["delete_marker"]
    listing = {"bucket": bucket, "prefix": key, "limit": 1}
    page = client.call("cairn_list_object_versions", listing)
    assert page["versions"] == [{
        "key": key, "version_id": marker["version_id"], "is_latest": True, "delete_marker": True,
    }]
    for version_id in (newer["version_id"], version):
        page = client.call("cairn_list_object_versions", {**listing, "cursor": page["next_cursor"]})
        assert page["versions"][0]["version_id"] == version_id and not page["versions"][0]["delete_marker"]
    assert "next_cursor" not in page
    object_version = {"bucket": bucket, "key": key, "version_id": version}
    tag_set = [{"key": "stage", "value": "initial"}]
    assert client.call("cairn_replace_object_tags", {"object": object_version, "tags": tag_set})["ok"]
    assert client.call("cairn_get_object_tags", object_version)["tags"] == tag_set
    assert client.call("cairn_replace_object_tags", {"object": object_version, "tags": []})["ok"]
    assert client.call("cairn_get_object_tags", object_version)["tags"] == []
    target = workspace / "download"
    cli(binary, env, "object", "get", bucket, key, "--version-id", version, "-o", str(target))
    assert target.read_bytes() == payload + b"multipart tail"
    cli(binary, env, "object", "get", bucket, key, "--version-id", "missing", "-o", str(target), expected=1)
    assert target.read_bytes() == payload + b"multipart tail"
    for selected in (marker["version_id"], version, newer["version_id"]):
        cli(binary, env, "object", "delete", bucket, key, "--version-id", selected)


def exercise_connection_flags(binary, client_env):
    args = [
        "mcp",
        "--api-endpoint", client_env["CAIRN_API_ENDPOINT"],
        "--access-key", client_env["CAIRN_ACCESS_KEY"],
        "--secret-key", client_env["CAIRN_SECRET_KEY"],
    ]
    conflicting_env = {
        **client_env,
        "CAIRN_API_ENDPOINT": "http://127.0.0.1/not-an-origin",
        "CAIRN_ACCESS_KEY": "wrong-access-key",
        "CAIRN_SECRET_KEY": "wrong-secret-key",
    }
    with child([binary, *args], conflicting_env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
        client = Stdio(process, modern=True)
        assert client.call("cairn_list_buckets", {})["buckets"] == []
        client.close()
    stdout, stderr = cli(binary, client_env, "mcp", "--json", expected=1)
    assert not stdout and b"MCP already uses JSON-RPC" in stderr


def exercise_admin(binary, client_env, directory):
    with child([binary, "mcp"], {**client_env, "CAIRN_MCP_EXPOSE_LINKS": "true"},
               stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
        client = Stdio(process, modern=True)
        discovered = client.send("server/discover", {"_meta": client.meta})
        assert {LATEST, LEGACY} == set(discovered["supportedVersions"])
        assert len(json.dumps(discovered, ensure_ascii=False).encode()) < 12 * 1024
        unsupported = client.send("tools/list", {
            "_meta": {**client.meta, "io.modelcontextprotocol/protocolVersion": "2099-01-01"},
        }, error_code=-32022)
        assert set(unsupported["data"]["supported"]) == {LATEST, LEGACY}
        tools = client.tools()
        assert tools["cairn_list_objects"]["annotations"]["readOnlyHint"] is True
        assert tools["cairn_delete_object"]["annotations"]["destructiveHint"] is True
        assert "outputSchema" in tools["cairn_list_objects"]
        assert len(json.dumps(tools, ensure_ascii=False).encode()) < 12 * 1024
        bucket = {"bucket": "mcp-conformance"}
        assert client.call("cairn_create_bucket", bucket)["ok"]
        assert client.call("cairn_list_buckets", {})["buckets"] == [bucket["bucket"]]

        first = {**bucket, "key": "prefix/a café+%?.bin"}
        second = {**bucket, "key": "prefix/z.bin"}
        invalid = client.send("tools/call", {
            "name": "cairn_delete_bucket",
            "arguments": {**bucket, "unexpected": True},
            "_meta": client.meta,
        })
        assert invalid.get("isError") is True
        assert "unknown field `unexpected`" in invalid["content"][0]["text"]
        assert client.call("cairn_list_buckets", {})["buckets"] == [bucket["bucket"]]
        payload = bytes(range(256)) * (24 * 1024)
        for target, data in ((first, payload), (second, b"second")):
            put = client.call("cairn_prepare_transfer", {"object": target, "direction": "upload"})
            assert put["method"] == "PUT"
            assert put["required_headers"] == {"if-none-match": "*"}
            assert http(put["url"], "PUT", data, headers=put["required_headers"]) == b""
            assert client.call("cairn_stat_object", target)["size"] == len(data)
        put = client.call("cairn_prepare_transfer", {"object": second, "direction": "upload"})
        for headers, expected in (({}, 403), (put["required_headers"], 412)):
            try:
                http(put["url"], "PUT", b"replacement", headers=headers)
            except HTTPError as error:
                assert error.code == expected
            else:
                raise AssertionError("create-only link allowed replacing an existing object")

        listing = {**bucket, "prefix": "prefix/", "limit": 1}
        page = client.call("cairn_list_objects", listing)
        assert [row["key"] for row in page["objects"]] == [first["key"]]
        tail = client.call("cairn_list_objects", {**listing, "cursor": page["next_cursor"]})
        assert [row["key"] for row in tail["objects"]] == [second["key"]]
        assert "next_cursor" not in tail
        first_cli, _ = cli(binary, client_env, "object", "ls", bucket["bucket"], "--limit", "1", "--json")
        cursor = json.loads(first_cli)["next"]
        tail_cli, _ = cli(
            binary, client_env, "object", "ls", bucket["bucket"], "--limit", "1", "--cursor", cursor, "--json"
        )
        assert [row["key"] for row in json.loads(tail_cli)["objects"]] == [second["key"]]

        download = client.call("cairn_prepare_transfer", {"object": first, "direction": "download"})
        assert download["method"] == "GET"
        assert hashlib.sha256(http(download["url"])).digest() == hashlib.sha256(payload).digest()
        share = client.call("cairn_create_share", {"object": second})
        assert http(share["url"]) == b"second"
        target_share = {**bucket, "share_id": share["id"]}
        status = client.call("cairn_get_share", target_share)
        assert status["status"] == "active" and status["key"] == second["key"]
        assert "url" not in status and "token" not in status
        assert client.call("cairn_revoke_share", target_share)["ok"]
        try:
            http(share["url"])
        except HTTPError as error:
            assert error.code == 410
        else:
            raise AssertionError("revoked share still served bytes")
        for target in (first, second):
            assert client.call("cairn_delete_object", target)["deleted"]
        exercise_cli(binary, client_env, directory, bucket["bucket"], payload, client)
        assert client.call("cairn_delete_bucket", bucket)["ok"]
        client.close()


def exercise_member(binary, endpoint, client_env, authorization, directory):
    auth = {"Authorization": authorization}
    bucket = "mcp-scoped"
    http(f"{endpoint}/{bucket}", "PUT", headers=auth)
    for key in ("allowed.bin", "private.bin"):
        http(f"{endpoint}/{bucket}/{key}", "PUT", b"contents", auth)
    member = json.loads(http(
        endpoint + "/api/v1/users", "POST",
        b'{"display_name":"MCP conformance member","role":"member"}',
        {**auth, "Content-Type": "application/json"},
    ))
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket}"},
            {"Effect": "Allow", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{bucket}/allowed.bin"},
        ],
    }
    policy_file = Path(directory) / "member-policy.json"
    policy_file.write_text(json.dumps(policy))
    policy_path = f"/users/{member['id']}/policy"
    cli(binary, client_env, "api", "request", "PUT", policy_path, "--file", str(policy_file))
    member_env = {
        **client_env,
        "CAIRN_ACCESS_KEY": member["bearer_access_key_id"],
        "CAIRN_SECRET_KEY": member["bearer_secret"],
    }
    with child([binary, "mcp"], member_env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
        client = Stdio(process, modern=False)
        result = client.send("initialize", {
            "protocolVersion": LEGACY, "capabilities": {},
            "clientInfo": {"name": "cairn-conformance", "version": "1"},
        })
        assert result["protocolVersion"] == LEGACY
        client.send("notifications/initialized", notification=True)
        assert "cairn_prepare_transfer" not in client.tools()
        assert "cairn_create_share" not in client.tools()
        assert client.call("cairn_list_buckets", {})["buckets"] == []
        listing = client.call("cairn_list_objects", {"bucket": bucket})
        assert [row["key"] for row in listing["objects"]] == ["allowed.bin", "private.bin"]
        assert client.call("cairn_stat_object", {"bucket": bucket, "key": "allowed.bin"})["size"] == 8
        client.call("cairn_stat_object", {"bucket": bucket, "key": "private.bin"}, denied=True)
        client.call("cairn_delete_object", {"bucket": bucket, "key": "allowed.bin"}, denied=True)
        downloaded, _ = cli(binary, member_env, "s3", "request", "GET", f"/{bucket}/allowed.bin")
        assert downloaded == b"contents"
        cli(binary, member_env, "s3", "request", "GET", f"/{bucket}/private.bin", expected=1)
        cli(binary, member_env, "api", "request", "GET", "/overview", expected=1)
        client.call("cairn_revoke_share", {
            "bucket": bucket, "share_id": "0123456789abcdef0123456789abcdef",
        }, denied=True)
        cli(binary, client_env, "api", "request", "DELETE", policy_path)
        client.call("cairn_stat_object", {"bucket": bucket, "key": "allowed.bin"}, denied=True)
        cli(binary, member_env, "s3", "request", "GET", f"/{bucket}/allowed.bin", expected=1)
        assert http(f"{endpoint}/{bucket}/allowed.bin", headers=auth) == b"contents"
        client.close()


def main():
    binary = str(Path(os.environ.get("BIN", "target/debug/cairn")).resolve())
    client = str(Path(os.environ.get("CLI_BIN", binary)).resolve())
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    address = f"127.0.0.1:{port}"
    endpoint = f"http://{address}"
    access = "cairn-mcp-conformance"
    secret = secrets.token_hex(32)
    with tempfile.TemporaryDirectory(prefix="cairn-mcp-") as workspace:
        data = str(Path(workspace) / "node")
        client_env = {
            "PATH": os.defpath,
            "HOME": data,
            "CAIRN_API_ENDPOINT": endpoint,
            "CAIRN_ACCESS_KEY": access,
            "CAIRN_SECRET_KEY": secret,
        }
        server_env = {
            "PATH": os.defpath,
            "HOME": data,
            "CAIRN_DATA_DIR": data,
            "CAIRN_DB_PATH": f"{data}/cairn.sqlite3",
            "CAIRN_API_ADDR": address,
            "CAIRN_CONSOLE_ADDR": "off",
            "CAIRN_API_PUBLIC_URL": endpoint,
            "CAIRN_MASTER_KEY": secrets.token_hex(32),
            "CAIRN_ROOT_ACCESS_KEY": access,
            "CAIRN_ROOT_SECRET_KEY": secret,
        }
        with child([binary, "serve"], server_env, stdout=subprocess.DEVNULL) as node:
            deadline = time.monotonic() + 30
            while True:
                try:
                    http(endpoint + "/readyz")
                    break
                except OSError:
                    assert node.poll() is None and time.monotonic() < deadline, "node never became ready"
                    time.sleep(0.1)
            exercise_connection_flags(client, client_env)
            exercise_admin(client, client_env, workspace)
            exercise_member(client, endpoint, client_env, f"Bearer {access}.{secret}", workspace)
    print("CLI and MCP conformance passed: multipart, versions, discovery, paging, transfers, sharing, authorization")


if __name__ == "__main__":
    main()
