"""Exercise the workflow's actual reissue step with draft assets and a real Git ref lease."""

import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest


WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/release.yml"
TAG = "v2026.12.28"
TAG_REF = f"refs/tags/{TAG}"


def workflow_step(name):
    pattern = rf"      - name: {re.escape(name)}\n.*?        run: \|\n((?:          [^\n]*\n|\n)+)"
    return textwrap.dedent(re.search(pattern, WORKFLOW.read_text(), re.S)[1])


def git(*args, **kwargs):
    return subprocess.check_output(["git", *args], text=True, **kwargs).strip()


def simulate_github(args):
    fixture = Path(os.environ["MOCK_GITHUB"])
    state_file = fixture / "state.json"
    state = json.loads(state_file.read_text())
    releases = state["releases"]
    operation = state.get("fault")
    repo = fixture / "owner/repo.git"

    def ref_sha():
        return git("--git-dir", repo, "rev-parse", TAG_REF)

    def event(name):
        with (fixture / "events").open("a") as log:
            log.write(f"{name}\n")

    if args[0] == "api":
        if args[1] == "--paginate" and "/git/matching-refs/" in args[2]:
            refs = git("--git-dir", repo, "for-each-ref", "--format=%(refname)", "refs/tags")
            print(refs)
            return
        elif args[1] == "--paginate":
            response = [[release for release in releases
                         if operation != "draft-list-lags" or not release["draft"]]]
        elif "/compare/" in args[1]:
            base = args[1].split("/")[-1].split("...")[0]
            response = {"status": state.get("comparison", "ahead"),
                        "merge_base_commit": {"sha": state.get("merge_base", base)}}
        elif "/git/ref/tags/" in args[1]:
            ref = f"refs/tags/{args[1].split('/')[-1]}"
            response = {"ref": ref, "object": {"type": "commit",
                                                "sha": git("--git-dir", repo, "rev-parse", ref)}}
        elif args[1:3] == ["--method", "POST"]:
            fields = dict(field.split("=", 1) for field in args[5::2])
            assert fields["draft"] == "true" and fields["make_latest"] == "false"
            response = {"id": 2, "draft": True, "prerelease": False, "assets": [],
                        **{key: fields[key] for key in ("tag_name", "name", "target_commitish", "body")}}
            releases.append(response)
            event("create-draft")
        else:
            release_id = int(next(arg for arg in args if arg.startswith("/repos/")).split("/")[-1])
            response = next(release for release in releases if release["id"] == release_id)
            if args[1:3] == ["--method", "DELETE"]:
                assert ref_sha() == os.environ["GITHUB_SHA"]
                releases.remove(response)
                event("delete-prior")
                response = None
            elif args[1:3] == ["--method", "PATCH"]:
                assert ref_sha() == os.environ["GITHUB_SHA"]
                assert all(release["tag_name"] != TAG for release in releases)
                if operation == "publish":
                    sys.exit("injected publish failure")
                fields = dict(field.split("=", 1) for field in args[5::2])
                assert fields["draft"] == "false" and fields["make_latest"] == "true"
                response.update(tag_name=fields["tag_name"], draft=False, body=fields["body"],
                                target_commitish=fields["target_commitish"])
                event("publish")
        if response is not None:
            print(json.dumps(response))
    else:
        _, command, candidate, *_ = args
        if command == "view":
            if state.get("visibility_delay", 0):
                state["visibility_delay"] -= 1
                state_file.write_text(json.dumps(state))
                event("draft-lookup-delay")
                sys.exit("draft has not replicated to the tag lookup")
            staged = next(release for release in releases if release["tag_name"] == candidate)
            print(json.dumps({"tagName": staged["tag_name"], "isDraft": staged["draft"],
                              "apiUrl": f'https://api.github.com/repos/owner/repo/releases/{staged["id"]}'}))
        elif command == "upload":
            staged = next(release for release in releases if release["tag_name"] == candidate)
            staged["assets"] = []
            for name in args[args.index("--clobber") + 1:]:
                path = Path(name)
                shutil.copyfile(path, fixture / "uploads" / path.name)
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                staged["assets"].append({"name": path.name, "digest": f"sha256:{digest}", "state": "uploaded"})
            event("upload")
        elif command == "download":
            destination = Path(args[args.index("--dir") + 1])
            for asset in (fixture / "uploads").iterdir():
                shutil.copyfile(asset, destination / asset.name)
            event("download")
            if operation == "corrupt":
                (destination / "fixture-binary").write_bytes(b"wrong bytes")
            if operation == "race":
                git("--git-dir", repo, "update-ref", TAG_REF, state["raced_sha"])
        else:
            raise AssertionError(args)
    state_file.write_text(json.dumps(state))


class ReissueTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.env = {
            **os.environ, "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
            "GITHUB_SERVER_URL": self.root.as_uri(), "GITHUB_RUN_ID": "100",
            "GITHUB_API_URL": "https://api.github.com",
            "GITHUB_OUTPUT": str(self.root / "output"), "RUNNER_TEMP": temporary.name,
            "REPOSITORY": "owner/repo", "GH_VERSION": "fixture", "TAG": TAG,
            "IMAGE": "ghcr.io/owner/repo", "DIGEST": f"sha256:{'a' * 64}",
            "MOCK_GITHUB": temporary.name,
        }
        source = self.root / "work"
        source.mkdir()

        def source_git(*args):
            return git("-C", source, *args, env=self.env, stderr=subprocess.DEVNULL)

        source_git("init", "-q")
        for description in ("published", "replacement", "unrelated update"):
            source_git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
                       "commit", "--allow-empty", "-qm", description)
        self.previous, self.replacement, self.raced = source_git("rev-list", "--reverse", "HEAD").splitlines()
        source_git("tag", TAG, self.previous)
        self.remote = self.root / "owner/repo.git"
        self.remote.parent.mkdir()
        git("clone", "-q", "--bare", source, self.remote, env=self.env)
        self.env.update(GITHUB_SHA=self.replacement, REISSUE_FROM=self.previous)
        self.state_file = self.root / "state.json"
        self.state_file.write_text(json.dumps({
            "releases": [{"id": 1, "tag_name": TAG, "target_commitish": self.previous,
                          "draft": False, "prerelease": False, "immutable": False}],
            "raced_sha": self.raced,
        }))
        self.events_file = self.root / "events"
        self.events_file.touch()
        (self.root / "uploads").mkdir()
        rel = self.root / "rel"
        rel.mkdir()
        content = b"signed bundle fixture"
        (rel / "fixture-binary").write_bytes(content)
        (rel / "PUBLISH-MANIFEST.sha256").write_text(
            f"{hashlib.sha256(content).hexdigest()}  fixture-binary\n"
        )
        gh = self.root / "gh_fixture_linux_amd64/bin/gh"
        gh.parent.mkdir(parents=True)
        gh.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} "
                      f'{shlex.quote(__file__)} fixture-gh "$@"\n')
        gh.chmod(0o700)

    def state(self):
        return json.loads(self.state_file.read_text())

    def fault(self, fault):
        self.state_file.write_text(json.dumps({**self.state(), "fault": fault}))

    def events(self):
        return self.events_file.read_text().splitlines()

    def ref(self):
        return git("--git-dir", self.remote, "rev-parse", TAG_REF, env=self.env)

    def reissue(self, **overrides):
        return subprocess.run(
            ["bash", "-ec", workflow_step("Reissue the exact tag from a verified run-owned draft")],
            cwd=self.root, env={**self.env, **overrides}, capture_output=True, text=True,
        )

    def test_replaces_the_release_with_the_same_tag_only_after_download(self):
        result = self.reissue()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.ref(), self.replacement)
        self.assertEqual(self.events(), ["create-draft", "upload", "download", "delete-prior", "publish"])
        self.assertEqual([release["tag_name"] for release in self.state()["releases"]], [TAG])

    def test_stale_release_list_and_delayed_draft_lookup_do_not_abort(self):
        self.state_file.write_text(json.dumps({
            **self.state(), "fault": "draft-list-lags", "visibility_delay": 1,
        }))
        result = self.reissue()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("draft-lookup-delay", self.events())
        self.assertEqual(self.ref(), self.replacement)

    def test_wrong_prior_sha_refuses_without_mutation(self):
        result = self.reissue(REISSUE_FROM=self.raced)
        self.assertIn("tag changed", result.stderr)
        self.assertEqual(self.ref(), self.previous)
        self.assertEqual(self.events(), [])

    def test_non_descendant_fails_before_creating_a_draft(self):
        self.state_file.write_text(json.dumps({**self.state(), "comparison": "diverged"}))
        result = self.reissue()
        self.assertIn("must descend", result.stderr)
        self.assertEqual(self.ref(), self.previous)
        self.assertEqual(self.events(), [])

    def test_corrupt_download_preserves_tag_and_published_release(self):
        self.fault("corrupt")
        result = self.reissue()
        self.assertIn("assets differ", result.stderr)
        self.assertEqual(self.ref(), self.previous)
        self.assertNotIn("delete-prior", self.events())

    def test_atomic_ref_lease_refuses_a_racing_tag_move(self):
        self.fault("race")
        result = self.reissue()
        self.assertIn("stale info", result.stderr)
        self.assertEqual(self.ref(), self.raced)
        self.assertNotIn("delete-prior", self.events())

    def test_failed_publication_resumes_only_from_this_runs_verified_draft(self):
        self.fault("publish")
        result = self.reissue()
        self.assertIn("injected publish failure", result.stderr)
        self.assertEqual(self.ref(), self.replacement)
        self.assertEqual(self.events()[-1], "delete-prior")
        self.assertIn("only resume", self.reissue(GITHUB_RUN_ID="101").stderr)
        self.fault(None)
        result = self.reissue()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.events().count("upload"), 1)
        self.assertEqual(self.events()[-1], "publish")

    def test_reissue_and_restore_inputs_select_only_date_tags(self):
        step = workflow_step("Compute immutable release coordinates")
        inputs = {"REISSUE_TAG": TAG, "REISSUE_FROM": self.previous,
                  "RESTORE_FROM_TAG": "", "RESTORE_FROM_SHA": ""}
        restore = {"REISSUE_TAG": "", "REISSUE_FROM": "",
                   "RESTORE_FROM_TAG": f"{TAG}.1", "RESTORE_FROM_SHA": self.previous}
        for changes, succeeds in [
            ({}, True), (restore, True),
            ({"REISSUE_FROM": ""}, False), ({"REISSUE_TAG": ""}, False),
            ({"REISSUE_TAG": f"{TAG}.1"}, False), ({"REISSUE_FROM": self.replacement}, False),
            ({"RESTORE_FROM_TAG": f"{TAG}.1", "RESTORE_FROM_SHA": self.previous}, False),
            ({**restore, "RESTORE_FROM_TAG": TAG}, False),
            ({**restore, "RESTORE_FROM_SHA": ""}, False),
        ]:
            with self.subTest(changes=changes):
                result = subprocess.run(
                    ["bash", "-ec", step],
                    env={**self.env, **inputs, **changes},
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode == 0, succeeds, result.stderr)
        self.assertIn(f"version={TAG}", (self.root / "output").read_text().splitlines())

    def test_restore_accepts_only_the_verified_suffixed_predecessor(self):
        successor = f"{TAG}.1"
        git("--git-dir", self.remote, "update-ref", f"refs/tags/{successor}", self.previous)
        old_release = {**self.state()["releases"][0], "tag_name": successor}
        step = workflow_step("Check release state and recover ordinary exact-commit drafts")
        guard = step.split('refuse_newer_calver "$releases_json"\n', 1)[0]
        guard += 'refuse_newer_calver "$releases_json"\n'
        for releases, expected_sha, comparison, succeeds in [
            ([old_release], self.previous, "ahead", True),
            ([old_release], self.raced, "ahead", False),
            ([old_release], self.previous, "diverged", False),
            ([{**old_release, "immutable": True}], self.previous, "ahead", False),
            ([], self.previous, "ahead", False),
            ([old_release, {**old_release, "tag_name": f"{TAG}.2"}], self.previous, "ahead", False),
        ]:
            with self.subTest(releases=releases, expected_sha=expected_sha, comparison=comparison):
                self.state_file.write_text(json.dumps({"releases": releases, "comparison": comparison}))
                result = subprocess.run(
                    ["bash", "-ec", guard], cwd=self.root,
                    env={**self.env, "REISSUE_FROM": "", "RESTORE_FROM_TAG": successor,
                         "RESTORE_FROM_SHA": expected_sha},
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode == 0, succeeds, result.stderr)
        self.state_file.write_text(json.dumps({"releases": [old_release]}))
        git("--git-dir", self.remote, "update-ref", f"refs/tags/{TAG}.2", self.previous)
        result = subprocess.run(
            ["bash", "-ec", guard], cwd=self.root,
            env={**self.env, "REISSUE_FROM": "", "RESTORE_FROM_TAG": successor,
                 "RESTORE_FROM_SHA": self.previous},
            capture_output=True, text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"newer CalVer tag {TAG}.2 exists", result.stderr)


if __name__ == "__main__" and sys.argv[1:2] == ["fixture-gh"]:
    simulate_github(sys.argv[2:])
