use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_cairn-cli");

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
