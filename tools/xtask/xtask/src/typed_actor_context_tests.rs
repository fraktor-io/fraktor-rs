// SPDX-License-Identifier: Apache-2.0
//! `xtask typed-actor-context-tests`: every public method of the typed `ActorContext` needs a test
//! on `ActorTestKit`, which runs a real actor system (#2039, #2164). One `#[test]` body holds the
//! kit and the call, so nothing is resolved across functions, files or builds. The decisions are
//! `check_domain::typed_actor_context_tests`.

use std::{
  collections::BTreeSet,
  path::{Path, PathBuf},
  process::ExitCode,
};

use check_domain::typed_actor_context_tests::{
  is_missing, is_real_path_test,
  surface::methods,
  test_code::{mentions_cfg, tests},
  verdict,
  wiring::{harness_modules, manifest_tests},
  EntryPoint, Harness, TestFile, Verdict,
};

use crate::lean_omega::read_text;

#[cfg(test)]
#[path = "typed_actor_context_tests_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask typed-actor-context-tests [--root DIR]";
const ACTOR_CONTEXT: &str = "crates/actor-typed/kernel/src/context/actor_context.rs";
const MANIFEST: &str = "crates/actor-testkit-typed/bundle/Cargo.toml";
const HARNESS: &str = "crates/actor-testkit-typed/bundle/tests/integration.rs";
const HARNESS_NAME: &str = "integration";
const TESTKIT_TESTS: &str = "crates/actor-testkit-typed/bundle/tests";
const SUGGESTED_TEST: &str = "crates/actor-testkit-typed/bundle/tests/actor_context_real_system_test.rs";

#[derive(Debug, PartialEq, Eq)]
struct Report {
  verdict: Verdict,
  missing: Vec<String>,
}

fn read_source(path: &Path) -> Result<Vec<char>, String> {
  Ok(read_text(path)?.replace("\r\n", "\n").replace('\r', "\n").chars().collect())
}

/// The methods that the real-path tests directly in the `tests` directory call on a context.
fn called_methods(root: &Path) -> Result<BTreeSet<String>, String> {
  let in_manifest = manifest_tests(&read_text(&root.join(MANIFEST))?);
  let source = read_source(&root.join(HARNESS))?;
  let harness = Harness { in_manifest: in_manifest.contains(HARNESS_NAME), mentions_cfg: mentions_cfg(&source) };
  let in_harness = harness_modules(&source);
  let mut called = BTreeSet::new();
  for name in in_manifest.union(&in_harness) {
    let path = root.join(TESTKIT_TESTS).join(format!("{name}.rs"));
    if !path.is_file() {
      continue;
    }
    let source = read_source(&path)?;
    let file = TestFile {
      in_manifest:  in_manifest.contains(name),
      in_harness:   in_harness.contains(name),
      mentions_cfg: mentions_cfg(&source),
    };
    called.extend(
      tests(&source).into_iter().filter(|test| is_real_path_test(harness, file, test.body)).flat_map(|test| test.calls),
    );
  }
  Ok(called)
}

fn inspect(root: &Path) -> Result<Report, String> {
  let methods = methods(&read_source(&root.join(ACTOR_CONTEXT))?);
  let called = called_methods(root)?;
  let points: Vec<_> = methods
    .iter()
    .map(|method| EntryPoint { declared: method.declared, called: called.contains(&method.name) })
    .collect();
  let missing = methods.iter().zip(&points).filter(|(_, point)| is_missing(**point));
  Ok(Report { verdict: verdict(&points), missing: missing.map(|(method, _)| method.name.clone()).collect() })
}

fn check(root: &Path) -> Result<bool, String> {
  if !root.join(ACTOR_CONTEXT).is_file() {
    return Err(format!("{ACTOR_CONTEXT} not found under {}", root.display()));
  }
  let Report { verdict, missing } = inspect(root)?;
  let (required, count) = match verdict {
    | Verdict::NoEntryPoint => return Err(format!("no public ActorContext methods found in {ACTOR_CONTEXT}")),
    | Verdict::Covered { required } => (required, 0),
    | Verdict::Missing { required, missing } => (required, missing),
  };
  for method in missing {
    eprintln!(
      "{ACTOR_CONTEXT}: ActorContext::{method} に ActorTestKit の実系試験が無い。{SUGGESTED_TEST} に、ActorTestKit:: と \
       ctx.{method}( を同じ #[test] の本体に書いた試験を足す（補助関数の中の呼び出しと、cfg を含むファイルの試験は数えない）"
    );
  }
  println!("typed ActorContext tests: {}/{required} covered, {count} missing", required - count);
  Ok(count == 0)
}

fn parse_args(args: &[String]) -> Option<PathBuf> {
  match args {
    | [] => Some(PathBuf::from(".")),
    | [flag, root] if flag == "--root" && !root.starts_with('-') => Some(PathBuf::from(root)),
    | [root] => root.strip_prefix("--root=").map(PathBuf::from),
    | _ => None,
  }
}

/// Exits 0 when every method has a test, 1 when one has none, and 2 when the arguments or the files
/// cannot be read.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  let Some(root) = parse_args(args) else {
    eprintln!("{USAGE}");
    return ExitCode::from(2);
  };
  match check(&root) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::FAILURE,
    | Err(err) => {
      eprintln!("error: {err}");
      ExitCode::from(2)
    },
  }
}
