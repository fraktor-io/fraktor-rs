// SPDX-License-Identifier: Apache-2.0
//! `xtask typed-actor-context-tests`: every public method of the typed `ActorContext` needs a test
//! on `ActorTestKit`, which runs a real actor system (#2039, #2164). The decisions are
//! `check_domain::typed_actor_context_tests`.

use std::{
  collections::{BTreeSet, VecDeque},
  fs, io,
  path::{Path, PathBuf},
  process::ExitCode,
};

use check_domain::typed_actor_context_tests::{
  is_missing, is_test_target,
  modules::{child_modules, test_targets, ChildModule},
  surface::methods,
  test_code::real_path_calls,
  verdict, EntryPoint, TestPlace, Verdict,
};

use crate::lean_omega::read_text;

#[cfg(test)]
#[path = "typed_actor_context_tests_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask typed-actor-context-tests [--root DIR]";
const ACTOR_CONTEXT: &str = "crates/actor-typed/kernel/src/context/actor_context.rs";
const TESTKIT_CRATE: &str = "crates/actor-testkit-typed/bundle";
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

fn is_rust_file(path: &Path) -> bool {
  path.extension().is_some_and(|extension| extension == "rs") && path.is_file()
}

/// Every Rust file below `dir`. A directory that is missing has none.
fn rust_files(dir: &Path) -> io::Result<BTreeSet<PathBuf>> {
  let (mut files, mut dirs) = (BTreeSet::new(), vec![dir.to_owned()]);
  while let Some(dir) = dirs.pop().filter(|dir| dir.is_dir()) {
    for entry in fs::read_dir(dir)? {
      let entry = entry?;
      if entry.file_type()?.is_dir() {
        dirs.push(entry.path());
      } else if is_rust_file(&entry.path()) {
        files.insert(entry.path());
      }
    }
  }
  Ok(files)
}

fn place(tests: &Path, file: &Path) -> TestPlace {
  let parts = file.strip_prefix(tests).map(|path| path.iter().collect::<Vec<_>>()).unwrap_or_default();
  match parts.as_slice() {
    | [_] => TestPlace::TopLevel,
    | [_, main] if *main == "main.rs" => TestPlace::DirectoryMain,
    | _ => TestPlace::Elsewhere,
  }
}

/// The module file of `mod <name>;` in `file`. A crate root and a `mod.rs` keep their modules
/// beside them.
fn module_file(file: &Path, is_root: bool, module: &ChildModule) -> Option<PathBuf> {
  let directory = file.parent()?;
  let mut path = if is_root || module.from_file_directory || file.ends_with("mod.rs") {
    directory.to_owned()
  } else {
    directory.join(file.file_stem()?)
  };
  path.extend(&module.directories);
  let candidates = [path.join(format!("{}.rs", module.name)), path.join(&module.name).join("mod.rs")];
  candidates.into_iter().find(|path| path.is_file())
}

/// The roots and every module file that they reach.
fn with_modules(roots: BTreeSet<PathBuf>) -> Result<BTreeSet<PathBuf>, String> {
  let mut visited = BTreeSet::new();
  let mut queue: VecDeque<_> = roots.into_iter().map(|path| (path, true)).collect();
  while let Some((file, is_root)) = queue.pop_front() {
    if visited.insert(file.clone()) {
      let modules = child_modules(&read_source(&file)?);
      queue.extend(modules.iter().filter_map(|module| Some((module_file(&file, is_root, module)?, false))));
    }
  }
  Ok(visited)
}

/// The files with the integration tests that Cargo builds for the test kit.
fn test_files(root: &Path) -> Result<BTreeSet<PathBuf>, String> {
  let (crate_dir, tests) = (root.join(TESTKIT_CRATE), root.join(TESTKIT_TESTS));
  let mut files = rust_files(&tests).map_err(|err| format!("failed to read {}: {err}", tests.display()))?;
  let manifest = crate_dir.join("Cargo.toml");
  if !manifest.is_file() {
    return Ok(files);
  }
  let targets = test_targets(&read_text(&manifest)?);
  let listed: BTreeSet<_> =
    targets.paths.iter().map(|path| crate_dir.join(path)).filter(|path| is_rust_file(path)).collect();
  files.extend(listed.iter().cloned());
  files.retain(|file| is_test_target(targets.autotests, listed.contains(file), place(&tests, file)));
  with_modules(files)
}

fn inspect(root: &Path) -> Result<Report, String> {
  let methods = methods(&read_source(&root.join(ACTOR_CONTEXT))?);
  let mut called = BTreeSet::new();
  for file in test_files(root)? {
    called.extend(real_path_calls(&read_source(&file)?));
  }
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
      "{ACTOR_CONTEXT}: ActorContext::{method} に ActorTestKit の実系試験が無い。{SUGGESTED_TEST}（または \
       {TESTKIT_TESTS}/ 配下の ActorTestKit 試験）に呼び出しを足す"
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
