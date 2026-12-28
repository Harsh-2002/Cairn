# cairn-client

The portable CLI and stdio MCP server (ARCH 24.2 and 24.4 in `docs/control-plane.md`).
`cairn-server` embeds this library for its remote commands; its local commands stay in the server.
The `cairn-cli` build target is published as `cairn`/`cairn.exe` by the user-facing installer.

Keep the client build independent of the node's storage, listeners, and embedded console. Exercise
client changes with `cargo test -p cairn-client` and the real-node `conformance/mcp.py` suite.
