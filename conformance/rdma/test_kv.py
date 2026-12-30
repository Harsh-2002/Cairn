import hashlib
import unittest

import kv


class PrefixTests(unittest.TestCase):
    def setUp(self):
        self.tokens = list(range(3 * kv.BLOCK_TOKENS))
        self.keys = kv.block_keys(kv.PROFILE, self.tokens)
        self.manifest = {"profile": kv.identity(kv.PROFILE), "blocks": [
            {"key": key, "version": f"v{i}", "sha256": hashlib.sha256(kv.tensor(key)).hexdigest()}
            for i, key in enumerate(self.keys)
        ]}
        self.calls = []

    def fetch(self, key, version):
        self.calls.append((key, version))
        return kv.tensor(key)

    def test_prefix_change_stops_at_first_changed_block(self):
        tokens = self.tokens.copy()
        tokens[kv.BLOCK_TOKENS] += 1
        self.assertNotEqual(kv.block_keys(kv.PROFILE, tokens)[2], self.keys[2])
        hits = kv.reuse(kv.PROFILE, tokens, self.manifest, self.fetch)
        self.assertEqual(hits, [kv.tensor(self.keys[0])])
        self.assertEqual(self.calls, [(self.keys[0], "v0")])

    def test_incomplete_tail_and_miss_stop_before_later_keys(self):
        self.assertEqual(kv.block_keys(kv.PROFILE, self.tokens[:-1]), self.keys[:2])
        hits = kv.reuse(kv.PROFILE, self.tokens, self.manifest,
                        lambda key, version: None if version == "v1" else self.fetch(key, version))
        self.assertEqual(len(hits), 1)
        self.assertEqual(len(self.calls), 1)

    def test_profile_mismatch_never_fetches(self):
        for field in kv.PROFILE:
            changed = {**kv.PROFILE, field: "other"}
            self.assertEqual(kv.reuse(changed, self.tokens, self.manifest, self.fetch), [])
        self.assertFalse(self.calls)

    def test_no_unpinned_or_corrupt_hit(self):
        for payload in (b"", bytes(kv.BLOCK_BYTES), bytes(kv.BLOCK_BYTES + 1)):
            with self.assertRaises(ValueError):
                kv.reuse(kv.PROFILE, self.tokens, self.manifest, lambda *_: payload)
        self.manifest["blocks"][0]["version"] = "null"
        with self.assertRaises(ValueError):
            kv.reuse(kv.PROFILE, self.tokens, self.manifest, self.fetch)
        self.assertFalse(self.calls)

    def test_failed_fetch_does_not_release_partial_prefix(self):
        def interrupted(key, version):
            if version == "v1":
                raise ConnectionResetError("link lost")
            return self.fetch(key, version)

        with self.assertRaises(ConnectionResetError):
            kv.reuse(kv.PROFILE, self.tokens, self.manifest, interrupted)
        self.assertEqual(self.calls, [(self.keys[0], "v0")])

    def test_excess_manifest_or_token_window_fails_before_io(self):
        with self.assertRaises(ValueError):
            kv.reuse(kv.PROFILE, self.tokens, {"profile": kv.identity(kv.PROFILE),
                     "blocks": self.manifest["blocks"] * kv.MAX_BLOCKS}, self.fetch)
        with self.assertRaises(ValueError):
            kv.reuse(kv.PROFILE, self.tokens * kv.MAX_BLOCKS, self.manifest, self.fetch)
        self.assertFalse(self.calls)


if __name__ == "__main__":
    unittest.main()
