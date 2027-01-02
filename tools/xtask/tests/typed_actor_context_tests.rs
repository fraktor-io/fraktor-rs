// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for the exit codes and the output of `xtask typed-actor-context-tests` (#2164).

use std::{fs, path::Path, process::Output};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

const CONTEXT: &str = "crates/actor-typed/kernel/src/context/actor_context.rs";
const TESTS: &str = "crates/actor-testkit-typed/bundle/tests";

fn run(dir: &Path, args: &[&str]) -> (Option<i32>, String, String) {
  let Output { status, stdout, stderr } = xtask_cli()
    .arg("typed-actor-context-tests")
    .args(args)
    .current_dir(dir)
    .output()
    .expect("spawn xtask typed-actor-context-tests");
  (status.code(), String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap())
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

#[test]
fn exits_0_on_this_repository() {
  let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let (code, stdout, stderr) = run(&repository, &[]);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
  assert!(stdout.starts_with("typed ActorContext tests: ") && stdout.ends_with(" covered, 0 missing\n"), "{stdout}");
}

#[test]
fn exits_1_and_names_the_method_that_only_a_stub_calls() {
  let tree = tempdir().unwrap();
  let root = tree.path();
  write(root, CONTEXT, "pub trait ActorContext {\n  fn self_ref(&self);\n  fn stop(&self);\n}\n");
  write(root, "crates/actor-testkit-typed/bundle/Cargo.toml", "[[test]]\npath = \"tests/a.rs\"\n");
  write(root, &format!("{TESTS}/integration.rs"), "mod b;\n");
  let test = |name: &str, kit: &str, method: &str| {
    format!("#[test]\nfn {name}() {{\n  {kit}::new();\n  run(|ctx| ctx.{method}());\n}}\n")
  };
  let real = test("real", "ActorTestKit", "self_ref");
  write(root, &format!("{TESTS}/a.rs"), &format!("{real}{}", test("stub", "BehaviorTestKit", "stop")));
  let fault = format!(
    "{CONTEXT}: ActorContext::stop に ActorTestKit の実系試験が無い。{TESTS}/actor_context_real_system_test.rs に、\
     ActorTestKit:: と ctx.stop( を同じ #[test] の本体に書いた試験を足す（補助関数の中の呼び出しと、cfg を含むファイルの試験は\
     数えない）\n"
  );
  assert_eq!(run(root, &[]), (Some(1), "typed ActorContext tests: 1/2 covered, 1 missing\n".to_owned(), fault));

  write(root, &format!("{TESTS}/b.rs"), &test("stops", "ActorTestKit", "stop"));
  let covered = "typed ActorContext tests: 2/2 covered, 0 missing\n".to_owned();
  assert_eq!(run(root, &[]), (Some(0), covered, String::new()));
}

#[test]
fn exits_2_without_the_context_and_on_wrong_arguments() {
  let empty = tempdir().unwrap();
  let absent = format!("error: {CONTEXT} not found under .\n");
  assert_eq!(run(empty.path(), &[]), (Some(2), String::new(), absent));
  let usage = "usage: xtask typed-actor-context-tests [--root DIR]\n".to_owned();
  for args in [&["--root"][..], &["--base", "HEAD"], &["self_ref"]] {
    assert_eq!(run(empty.path(), args), (Some(2), String::new(), usage.clone()), "{args:?}");
  }
}
