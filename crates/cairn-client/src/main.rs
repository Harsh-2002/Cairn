use std::process::ExitCode;

use cairn_client::{Cli, run};
use clap::Parser;

fn main() -> ExitCode {
    let Cli { opts, command } = Cli::parse();
    run(&opts, command)
}
