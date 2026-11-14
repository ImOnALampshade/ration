//! `ration`: a cgroup-based job manager for Claude Code.
//!
//! See `docs/DESIGN.md`. This file only wires the CLI to the subsystems.
//!
//! Fail-open rule: `enter` and `hook` must never break a Claude Code command.
//! Argument errors, panics and any other failure in those two paths exit 0
//! (`enter` prints at most one warning line to stderr; `hook` prints nothing).

mod client;
mod config;
mod daemon;
mod enter;
mod hook;
mod lanes;
mod setup;
mod status;
mod tui;

use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "ration", version, about = "A cgroup-based job manager for Claude Code")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Prefix of every Bash command: queue, wait for admission, adopt the
    /// parent shell into a job scope, set CPU affinity. Always exits 0.
    Enter(enter::EnterArgs),
    /// Claude Code hook handler. Always exits 0.
    Hook(hook::HookArgs),
    /// The queue and admission service (socket-activated or standalone).
    Daemon(daemon::DaemonArgs),
    /// Install limits, units, plugin, allow rule; detect agent-gate.
    Setup(setup::SetupArgs),
    /// Non-interactive summary.
    Status(status::StatusArgs),
}

/// Which fail-open path argv is headed for, decided before clap runs so
/// that even a parse error can be handled fail-open.
fn fail_open_kind(args: &[std::ffi::OsString]) -> Option<&'static str> {
    match args.get(1).and_then(|a| a.to_str()) {
        Some("enter") => Some("enter"),
        Some("hook") => Some("hook"),
        _ => None,
    }
}

fn main() -> ExitCode {
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if let Some(kind) = fail_open_kind(&args) {
        return run_fail_open(kind, args);
    }
    let cli = Cli::parse_from(args);
    let result = match cli.command {
        None => tui::run(),
        Some(Command::Daemon(a)) => daemon::run(a),
        Some(Command::Setup(a)) => setup::run(a),
        Some(Command::Status(a)) => status::run(a),
        // Handled by run_fail_open; unreachable in practice.
        Some(Command::Enter(_)) | Some(Command::Hook(_)) => Ok(()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ration: {e:#}");
            ExitCode::FAILURE
        }
    }
}

/// Run `enter` / `hook` so that nothing (bad args, panics) yields a non-zero
/// exit or stray output.
fn run_fail_open(kind: &'static str, args: Vec<std::ffi::OsString>) -> ExitCode {
    // Replace the default panic message with one quiet line (enter) or
    // nothing (hook: stdout/stderr may be parsed by Claude Code).
    std::panic::set_hook(Box::new(move |info| {
        if kind == "enter" {
            eprintln!("ration: internal error ({info}); running unconfined");
        }
    }));
    let outcome = std::panic::catch_unwind(move || match Cli::try_parse_from(args) {
        Ok(Cli {
            command: Some(Command::Enter(a)),
        }) => enter::run(a),
        Ok(Cli {
            command: Some(Command::Hook(a)),
        }) => hook::run(a),
        Ok(_) => {}
        Err(e) => {
            // --help / --version still print normally.
            if matches!(
                e.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                let _ = e.print();
            } else if kind == "enter" {
                eprintln!("ration: bad arguments to enter; running unconfined");
            }
        }
    });
    let _ = outcome;
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_is_well_formed() {
        Cli::command().debug_assert();
    }

    #[test]
    fn parses_subcommands() {
        let c = Cli::try_parse_from(["ration"]).unwrap();
        assert!(c.command.is_none());
        let c = Cli::try_parse_from([
            "ration", "enter", "--session", "s1", "--agent", "a", "--tool-use", "toolu_1", "--lane", "job",
        ])
        .unwrap();
        assert!(matches!(c.command, Some(Command::Enter(_))));
        let c = Cli::try_parse_from(["ration", "enter"]).unwrap();
        assert!(matches!(c.command, Some(Command::Enter(_))));
        for ev in ["session-start", "pre-tool-use", "post-tool-use", "session-end"] {
            let c = Cli::try_parse_from(["ration", "hook", ev]).unwrap();
            assert!(matches!(c.command, Some(Command::Hook(_))), "{ev}");
        }
        assert!(Cli::try_parse_from(["ration", "hook", "nope"]).is_err());
        for sub in ["daemon", "setup", "status"] {
            assert!(Cli::try_parse_from(["ration", sub]).is_ok(), "{sub}");
        }
    }

    #[test]
    fn fail_open_detection() {
        let a = |v: &[&str]| v.iter().map(std::ffi::OsString::from).collect::<Vec<_>>();
        assert_eq!(fail_open_kind(&a(&["ration", "enter", "--bogus"])), Some("enter"));
        assert_eq!(fail_open_kind(&a(&["ration", "hook"])), Some("hook"));
        assert_eq!(fail_open_kind(&a(&["ration", "status"])), None);
        assert_eq!(fail_open_kind(&a(&["ration"])), None);
    }
}
