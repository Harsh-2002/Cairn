use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const CLI: &str = env!("CARGO_BIN_EXE_cairn-cli");

fn credential_command(command: &str, json: bool, status: &str, body: &str) -> Output {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut child = Command::new(CLI)
        // Keep the native runtime environment while isolating the fixture's Cairn settings.
        .env_remove("CAIRN_LISTEN_ADDR")
        .env_remove("CAIRN_WEB_ADDR")
        .env_remove("CAIRN_PUBLIC_BASE_URL")
        .env_remove("CAIRN_ENDPOINT")
        .env_remove("CAIRN_S3_ENDPOINT")
        .env("CAIRN_API_ENDPOINT", endpoint)
        .env("CAIRN_ACCESS_KEY", "fixture-admin")
        .env("CAIRN_SECRET_KEY", "fixture-admin-credential")
        .args(["user", command, "fixture-user"])
        .args(if json { &["--json"][..] } else { &[] })
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "CLI exited before connecting: user {command} (json: {json})"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("CLI did not connect: user {command} (json: {json}): {error}");
            }
        }
    };
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut request = String::new();
    reader.read_line(&mut request).unwrap();
    let path = if command == "create" {
        "/api/v1/users"
    } else {
        "/api/v1/users/fixture-user/rotate-credentials"
    };
    assert!(request.starts_with(&format!("POST {path} HTTP/1.1")));
    let mut content_length = 0;
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((_, length)) = line
            .split_once(':')
            .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        {
            content_length = length.trim().parse().unwrap();
        }
    }
    let mut request_body = vec![0; content_length];
    reader.read_exact(&mut request_body).unwrap();
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    drop(stream);
    child.wait_with_output().unwrap()
}

#[test]
fn issued_credentials_are_stdout_only_and_error_bodies_never_escape() {
    let bearer = "issued-bearer-fixture";
    let s3 = "issued-s3-fixture";
    let reflected = "private-diagnostic-fixture";
    for command in ["create", "rotate"] {
        for json in [false, true] {
            let mut response = serde_json::json!({
                "bearer_access_key_id": "member-fixture",
                "bearer_secret": bearer,
            });
            if command == "create" {
                response["id"] = "fixture-user".into();
                response["s3_access_key_id"] = "s3-fixture".into();
                response["s3_secret_key"] = s3.into();
            }
            let output = credential_command(command, json, "200 OK", &response.to_string());
            assert!(output.status.success());
            assert!(output.stderr.is_empty());
            if json {
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
                    response
                );
            } else {
                let stdout = String::from_utf8(output.stdout).unwrap();
                assert!(stdout.contains(&format!("member-fixture.{bearer}")));
                assert_eq!(stdout.contains(s3), command == "create");
            }

            for (status, body, expected) in [
                (
                    "502 Bad Gateway",
                    format!(r#"{{"error":"{reflected}","request_id":"{bearer}"}}"#),
                    "credential request failed (HTTP 502)\n",
                ),
                (
                    "200 OK",
                    format!(
                        r#"{{"bearer_access_key_id":"member","bearer_secret":["{reflected}"]}}"#
                    ),
                    "malformed credential response\n",
                ),
            ] {
                let output = credential_command(command, json, status, &body);
                assert!(!output.status.success());
                assert!(output.stdout.is_empty());
                assert_eq!(
                    String::from_utf8(output.stderr)
                        .unwrap()
                        .replace("\r\n", "\n"),
                    expected
                );
            }
        }
    }
}

#[test]
fn standalone_binary_has_no_node_local_commands() {
    let output = Command::new(CLI).arg("--help").output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("mcp"));
    assert!(!help.lines().any(|line| {
        matches!(
            line.split_whitespace().next(),
            Some("serve" | "bootstrap" | "backup")
        )
    }));
    let audit = Command::new(CLI)
        .args(["replication", "audit", "--help"])
        .output()
        .unwrap();
    assert!(!audit.status.success());
}

#[test]
fn standalone_mcp_discovers_tools_over_native_pipes() {
    let mut child = Command::new(CLI)
        .arg("mcp")
        .env("CAIRN_API_ENDPOINT", "http://127.0.0.1:7373")
        .env("CAIRN_ACCESS_KEY", "fixture-access")
        .env("CAIRN_SECRET_KEY", "fixture-secret")
        .env_remove("CAIRN_MCP_EXPOSE_LINKS")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {"_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {}
        }}
    });
    writeln!(input, "{request}").unwrap();
    let mut line = String::new();
    let read = BufReader::new(child.stdout.take().unwrap()).read_line(&mut line);
    drop(input);
    let status = child.wait().unwrap();

    assert!(status.success(), "MCP process must exit on stdin EOF");
    assert!(read.unwrap() > 0, "expected one JSON-RPC reply");
    let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(reply["id"], 1);
    let tools = reply["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 11);
    assert!(
        tools
            .iter()
            .any(|tool| tool["name"] == "cairn_list_objects")
    );
}
