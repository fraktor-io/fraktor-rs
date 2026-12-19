// SPDX-License-Identifier: Apache-2.0
use std::{
  io::{self, Error, Write},
  process::ExitCode,
};

use xtask_domain::{
  script_report::{exit_code, outcome, Outcome},
  script_source::has_python_extension,
};

use crate::script_tree;

const MIGRATION: &str = "Move the implementation into Rust xtask and expose a fixed `makers ci-<task>` in the root \
                        Makefile.toml. Prove the decisions in Lean 4, run Quint Verify, and replay positive and negative \
                        model traces 1:1 against the real command.";

fn commit(args: &[String]) -> io::Result<String> {
  match args {
    | [] => script_tree::head(),
    | [flag, id] if flag == "--commit" && super::oid(id) => Ok(id.to_ascii_lowercase()),
    | _ => Err(Error::other("expected non-xtask-report [--commit <commit object ID>]")),
  }
}

fn in_scope(path: &str) -> bool {
  path.starts_with(".github/")
    || path.starts_with("scripts/")
    || path.starts_with("ledger/tools/")
    || (path.starts_with("tools/") && !path.starts_with("tools/doc-semantic-verify/"))
}

fn write_snapshot(commit: &str, mut stdout: impl Write, mut stderr: impl Write) -> io::Result<Outcome> {
  let snapshot = script_tree::read(|git| git.snapshot(commit))?;
  writeln!(stdout, "Non-xtask report scope: regular Python .py files in repository CI and tooling")?;
  writeln!(stdout, "Snapshot: commit={commit} tree={}", snapshot.tree)?;
  let mut complete = snapshot.missing_subtrees.is_empty();
  for (path, id) in snapshot.missing_subtrees {
    writeln!(stderr, "error: non-xtask analysis: {}: tree object unavailable ({id})", path.escape_debug())?;
  }
  let mut warnings = 0;
  for (path, entry) in snapshot.entries {
    if !entry.available {
      complete = false;
      writeln!(stderr, "error: non-xtask analysis: {}: source data unavailable ({})", path.escape_debug(), entry.id)?;
    } else if entry.mode.is_regular() && has_python_extension(path.as_bytes()) && in_scope(&path) {
      warnings += 1;
      writeln!(stdout, "warning: {}:1: Python source", path.escape_debug())?;
    }
  }
  if warnings > 0 {
    writeln!(stdout, "{MIGRATION}")?;
  }
  writeln!(stdout, "Non-xtask CI and tooling warnings: {warnings}")?;
  Ok(outcome(complete, warnings > 0))
}

pub(super) fn execute(args: &[String]) -> ExitCode {
  let mut stdout = io::stdout().lock();
  let mut stderr = io::stderr().lock();
  let outcome = match commit(args).and_then(|id| write_snapshot(&id, &mut stdout, &mut stderr)) {
    | Ok(outcome) => outcome,
    | Err(error) => {
      let _diagnostic = writeln!(stderr, "error: non-xtask analysis: {}", error.to_string().escape_debug());
      Outcome::AnalysisFailed
    },
  };
  ExitCode::from(exit_code(outcome))
}
