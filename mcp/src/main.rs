// SPDX-License-Identifier: AGPL-3.0-only
//! Entry point for the `tsdb-mcp` binary.

use std::io::{self, BufReader, BufWriter};
use std::process::ExitCode;

use tsdb_mcp::backend::LiveBackend;
use tsdb_mcp::cli::{CliAction, Transport, parse_env_args};
use tsdb_mcp::http::serve_http;
use tsdb_mcp::protocol::McpServer;

fn main() -> ExitCode {
    let cfg = match parse_env_args() {
        Ok(CliAction::Help(text)) => {
            print!("{text}");
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Version(text)) => {
            println!("{text}");
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run(cfg)) => cfg,
        Err(e) => {
            eprintln!("tsdb-mcp: {e}");
            return ExitCode::from(2);
        }
    };

    let read_only = cfg.read_only;
    let transport = cfg.transport.clone();
    let backend = LiveBackend::new(cfg);
    let mut server = McpServer::new(backend, read_only);

    let res = match transport {
        Transport::Stdio => {
            let stdin = io::stdin();
            let stdout = io::stdout();
            server.run_stdio(BufReader::new(stdin.lock()), BufWriter::new(stdout.lock()))
        }
        Transport::Http(addr) => serve_http(&addr, server),
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("tsdb-mcp: fatal I/O error: {e}");
            ExitCode::FAILURE
        }
    }
}
