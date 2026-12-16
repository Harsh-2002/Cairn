import assert from "node:assert/strict";
import { test } from "node:test";
import {
  initialPolicyDoc,
  policyToPreset,
  presetToPolicy,
  summarizePolicy,
} from "../src/lib/policy.ts";

test("Condition/Sid policies stay custom and mount emits the exact seed", () => {
  const seed = {
    Version: "2012-10-17",
    Statement: [
      {
        Sid: "RestrictToOffice",
        Effect: "Allow",
        Action: ["s3:GetObject"],
        Resource: ["arn:aws:s3:::docs/*"],
        Condition: { StringEquals: { "aws:SourceIp": "203.0.113.10/32" } },
      },
    ],
  };
  assert.deepEqual(policyToPreset(seed), { recognized: false });
  assert.equal(summarizePolicy(seed), "Custom policy");
  const emitted = initialPolicyDoc(seed);
  assert.deepEqual(emitted, seed, "a no-edit Save must preserve Condition and Sid exactly");
  assert.notEqual(emitted, seed, "emission is an independent parsed document");
});

test("extra document keys also block preset recovery", () => {
  const seed = {
    Version: "2012-10-17",
    Id: "tenant-boundary",
    Statement: [
      {
        Effect: "Allow",
        Action: ["s3:GetObject"],
        Resource: ["arn:aws:s3:::docs/*"],
      },
    ],
  };
  assert.deepEqual(policyToPreset(seed), { recognized: false });
  assert.deepEqual(initialPolicyDoc(seed), seed);
});

test("plain presets still render through the builder model", () => {
  const seed = presetToPolicy({ scope: "all", buckets: [], level: "read" });
  const preset = policyToPreset(seed);
  assert.equal(preset.recognized, true);
  assert.deepEqual(initialPolicyDoc(seed), seed);
});
