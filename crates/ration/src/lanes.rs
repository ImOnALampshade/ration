//! Lane classification (DESIGN.md §5).
//!
//! - `run_in_background = true` → [`Lane::Service`].
//! - Otherwise [`Lane::Fast`] only if the command is a single simple command,
//!   or a pipeline whose every stage is, and every stage matches the
//!   `fast_lane` allowlist. Any `;`, `&&`, `||`, `&`, newline, subshell,
//!   command substitution, or quoting we cannot follow → [`Lane::Job`].
//!   When unsure, `job`.
//!
//! This is a conservative scanner, not a shell parser; the original command
//! is never modified.

use anyhow::{Context, Result};
use ration_proto::Lane;
use regex::RegexSet;

/// Compiled fast-lane allowlist.
#[derive(Debug, Clone)]
pub struct FastLane {
    set: RegexSet,
}

impl FastLane {
    /// Compile the allowlist (normally `Config::fast_lane`).
    pub fn new<S: AsRef<str>>(patterns: &[S]) -> Result<FastLane> {
        let set = RegexSet::new(patterns.iter().map(|p| p.as_ref())).context("compiling fast_lane")?;
        Ok(FastLane { set })
    }

    /// An allowlist that matches nothing (everything becomes `job`).
    pub fn empty() -> FastLane {
        FastLane {
            set: RegexSet::empty(),
        }
    }

    /// Whether one trimmed simple command matches.
    pub fn matches(&self, simple_command: &str) -> bool {
        self.set.is_match(simple_command)
    }
}

/// Classify a Bash tool call.
pub fn classify(command: &str, run_in_background: bool, fast: &FastLane) -> Lane {
    if run_in_background {
        return Lane::Service;
    }
    match split_pipeline(command) {
        Some(stages) if !stages.is_empty() && stages.iter().all(|s| fast.matches(s)) => Lane::Fast,
        _ => Lane::Job,
    }
}

/// Split a command into trimmed pipeline stages if it is a plain pipeline of
/// simple commands. Returns `None` for anything compound or unclear.
///
/// Rejected outside quotes: `;`, `&` (incl. `&&`, `|&`, `&>`), `||`,
/// newline, `(`, `)`, `{`, `}` at word start, backticks, `$(`, `<(`, `>(`.
/// Inside double quotes: backticks and `$(`. Unterminated quotes or a
/// trailing backslash → `None`. Redirections like `> file` / `2>&1` are not
/// specially handled: `2>&1` contains `&`, so it is conservatively `job`.
pub fn split_pipeline(command: &str) -> Option<Vec<String>> {
    let mut stages = Vec::new();
    let mut cur = String::new();
    let mut chars = command.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    while let Some(c) = chars.next() {
        if in_single {
            if c == '\'' {
                in_single = false;
            }
            cur.push(c);
            continue;
        }
        if in_double {
            match c {
                '"' => in_double = false,
                '\\' => {
                    cur.push(c);
                    cur.push(chars.next()?);
                    continue;
                }
                '`' => return None,
                '$' if chars.peek() == Some(&'(') => return None,
                _ => {}
            }
            cur.push(c);
            continue;
        }
        match c {
            '\'' => in_single = true,
            '"' => in_double = true,
            '\\' => {
                let n = chars.next()?;
                if n == '\n' {
                    return None;
                }
                cur.push(c);
                cur.push(n);
                continue;
            }
            ';' | '&' | '\n' | '\r' | '`' | '(' | ')' => return None,
            '$' | '<' | '>' if chars.peek() == Some(&'(') => return None,
            '{' | '}' if cur.trim().is_empty() => return None,
            '|' => {
                if chars.peek() == Some(&'|') || chars.peek() == Some(&'&') {
                    return None;
                }
                let stage = cur.trim().to_string();
                if stage.is_empty() {
                    return None;
                }
                stages.push(stage);
                cur.clear();
                continue;
            }
            _ => {}
        }
        cur.push(c);
    }
    if in_single || in_double {
        return None;
    }
    let stage = cur.trim().to_string();
    if stage.is_empty() {
        return None;
    }
    stages.push(stage);
    Some(stages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_FAST_LANE;

    fn fast() -> FastLane {
        FastLane::new(DEFAULT_FAST_LANE).unwrap()
    }

    fn lane(cmd: &str) -> Lane {
        classify(cmd, false, &fast())
    }

    #[test]
    fn background_is_service() {
        assert_eq!(classify("ls", true, &fast()), Lane::Service);
        assert_eq!(classify("npm run dev", true, &fast()), Lane::Service);
    }

    #[test]
    fn simple_fast_commands() {
        for c in [
            "ls",
            "ls -la src",
            "  git status  ",
            "git diff HEAD~1",
            "git log --oneline -5",
            "rg 'foo|bar' src",
            "cat \"a;b.txt\"",
            "pwd",
            "which cargo",
            "head -n 5 file",
            "rg foo\\;bar",
        ] {
            assert_eq!(lane(c), Lane::Fast, "{c}");
        }
    }

    #[test]
    fn pipelines_of_fast_commands_are_fast() {
        assert_eq!(lane("git log | head -20"), Lane::Fast);
        assert_eq!(lane("cat x | rg y | tail -3"), Lane::Fast);
    }

    #[test]
    fn non_fast_and_compound_are_job() {
        for c in [
            "cargo build",
            "git commit -m x",
            "git statusx",
            "pwd -P",
            "ls; cargo build",
            "ls && cargo test",
            "ls || true",
            "ls &",
            "ls | xargs rm",
            "ls |& cat",
            "ls 2>&1",
            "ls\ncargo build",
            "(ls)",
            "{ ls; }",
            "ls $(cargo build)",
            "cat <(cargo build)",
            "ls `make`",
            "cat \"$(make)\"",
            "cat \"`make`\"",
            "ls 'unterminated",
            "ls \"unterminated",
            "ls \\",
            "",
            "   ",
            "| ls",
            "ls |",
            "FOO=1 ls",
            "ration enter --lane job; ls",
        ] {
            assert_eq!(lane(c), Lane::Job, "{c:?}");
        }
    }

    #[test]
    fn quoted_operators_are_ignored() {
        assert_eq!(split_pipeline("rg 'a && b; c | d'").unwrap(), vec!["rg 'a && b; c | d'"]);
        assert_eq!(split_pipeline("cat \"x|y\" | head").unwrap(), vec!["cat \"x|y\"", "head"]);
        assert_eq!(split_pipeline("cat 'it''s' | head").unwrap().len(), 2);
    }

    #[test]
    fn empty_allowlist() {
        assert_eq!(classify("ls", false, &FastLane::empty()), Lane::Job);
        assert!(FastLane::new(&["("]).is_err());
    }
}
