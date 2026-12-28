---
name: cairn
description: Use Cairn to list, inspect, upload, download, organize, or share objects in an S3-compatible store, or to connect an AI agent through the Cairn CLI and stdio MCP. Use for Cairn buckets, object versions, scoped credentials, and transfer troubleshooting.
---

# Cairn

Use the configured Cairn MCP connection for scoped object discovery and approved metadata operations. Use the Cairn CLI or an S3 client for direct file transfers. Cairn supports separate API and console origins; connect the CLI and MCP to the **API origin**.

## Connect and verify

1. Prefer an existing working MCP connection. Discover its tools and make a small read-only request against an authorized bucket or prefix. Configuration alone does not prove connectivity.
2. For setup, install the CLI using the [repository README](../../README.md#install-the-cli-and-mcp-client). Run `cairn mcp` as the MCP host's local stdio child: command `cairn`, arguments `["mcp"]`.
3. Supply `CAIRN_API_ENDPOINT`, `CAIRN_ACCESS_KEY`, and `CAIRN_SECRET_KEY` through the host's protected environment or secret store. Keep credentials out of arguments, source files, and responses. Keep the scope as narrow as the task permits.
4. For CLI use, start with `cairn --version`, then verify an authorized operation such as `cairn bucket ls` if the identity can list buckets. Consult `cairn --help` and the subcommand's `--help` for the installed version.

## Work with objects

- Confirm the bucket, full case-sensitive key (including any prefix), and version when relevant. Page through results only as needed, reusing cursors with the same filters.
- Transfer bytes directly between the file and S3. Avoid putting file content in chat or MCP messages. Preserve content type and metadata when requested; verify the resulting size or applicable checksum.
- Confirm the requested target before overwriting, deleting, changing access, or sharing. A delete marker and removal of a specific version are different operations.
- Treat presigned URLs and share links as credentials. Create them only when requested, use the shortest practical expiry, and avoid logging them. Link tools are opt-in and require a suitably authorized connection; see [MCP behavior and limits](../../docs/control-plane.md#244-model-context-protocol-over-stdio).
- On failure, distinguish a bad endpoint, an expired URL or credential, denied access, and an incorrect object key. A browser preview failure alone does not establish that the underlying object cannot be downloaded.

Report what succeeded and what could not be verified. Do not disclose credentials, private links, or unrelated bucket contents.
