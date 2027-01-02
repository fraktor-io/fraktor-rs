// SPDX-License-Identifier: Apache-2.0
//! Tests of `xtask typed-actor-context-tests` on small trees and on this repository (#2039, #2164).

use std::{fs, path::Path};

use tempfile::{tempdir, TempDir};

use super::{check, inspect, parse_args, ACTOR_CONTEXT, HARNESS, MANIFEST, TESTKIT_TESTS};

const CONTEXT: &str = "pub trait ActorContext<T: 'static> {\n  fn self_ref(&self);\n  fn spawn_child(&mut self);\n}\n\
                       impl<T: 'static> dyn ActorContext<T> + '_ {\n  pub fn spawn(&mut self) {\n    \
                       self.spawn_child();\n  }\n}\n";
const TARGETS: &str = "[package]\nautotests = false\n\n[[test]]\nname = \"a\"\npath = \"tests/a.rs\"\n\n[[test]]\nname = \"integration\"\npath = \"tests/integration.rs\"\n";
const REAL: &str =
  "#[test]\nfn real() {\n  let kit = ActorTestKit::new(\"Real\");\n  kit.spawn(Behaviors::receive(|ctx, _: \
                    ()| {\n    ctx.self_ref();\n    ctx.spawn();\n    Behaviors::same()\n  }));\n}\n";

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

/// A tree whose manifest names `tests/a.rs` and the harness.
fn tree(context: &str, harness: &str, tests: &[(&str, &str)]) -> TempDir {
  let tree = tempdir().unwrap();
  write(tree.path(), ACTOR_CONTEXT, context);
  write(tree.path(), MANIFEST, TARGETS);
  write(tree.path(), HARNESS, harness);
  for (name, text) in tests {
    write(tree.path(), &format!("{TESTKIT_TESTS}/{name}"), text);
  }
  tree
}

fn missing(context: &str, harness: &str, tests: &[(&str, &str)]) -> Vec<String> {
  inspect(tree(context, harness, tests).path()).unwrap().missing
}

#[test]
fn a_method_without_a_test_is_missing() {
  assert_eq!(missing(CONTEXT, "mod b;", &[("a.rs", REAL)]), [""; 0]);
  let of_trait = CONTEXT.replace("fn self_ref(&self);", "fn self_ref(&self);\n  fn untested(&mut self);");
  assert_eq!(missing(&of_trait, "mod b;", &[("a.rs", REAL)]), ["untested"]);
  let of_dyn = of_trait.replace("pub fn spawn", "pub fn pipe(&self) { self.untested() }\n  pub fn spawn");
  assert_eq!(missing(&of_dyn, "mod b;", &[("a.rs", REAL)]), ["pipe"]);
  let halves = [("a.rs", &*REAL.replace("ctx.spawn();", "")), ("b.rs", &*REAL.replace("ctx.self_ref();", ""))];
  assert_eq!(missing(CONTEXT, "mod b;", &halves), [""; 0]);
  assert_eq!(missing(CONTEXT, "mod b;", &halves[..1]), ["spawn"]);
}

#[test]
fn only_a_file_that_the_manifest_or_the_harness_names_counts() {
  let all = ["self_ref", "spawn"];
  for (harness, file, counts) in [
    ("", "a.rs", true),
    ("", "b.rs", false),
    ("mod b;", "b.rs", true),
    ("// mod b;", "b.rs", false),
    ("mod suite { mod b; }", "b.rs", false),
    ("mod suite {\n  mod b;\n}", "suite/b.rs", false),
    ("mod b;", "b/mod.rs", false),
    ("mod b;\nmod gone;", "b.rs", true),
  ] {
    let expected = if counts { &all[2..] } else { &all[..] };
    assert_eq!(missing(CONTEXT, harness, &[(file, REAL)]), expected, "{harness} {file}");
  }
  assert_eq!(missing(CONTEXT, "mod b;", &[("b.rs", "mod c;"), ("b/c.rs", REAL), ("c.rs", REAL)]), all);
  assert_eq!(missing(CONTEXT, "", &[("a.rs", &format!("#![cfg(unix)]\n{REAL}"))]), all);
}

#[test]
fn carriage_returns_change_nothing() {
  let windows = |text: &str| text.replace('\n', "\r\n");
  let test = windows(&REAL.replace("ctx.spawn();", "// note\n    ctx.spawn();"));
  assert_eq!(missing(&windows(CONTEXT), &windows("mod b;\nmod c;\n"), &[("c.rs", &test)]), [""; 0]);
}

#[test]
fn a_tree_that_cannot_be_read_is_an_error() {
  let empty = tempdir().unwrap();
  let absent = check(empty.path()).unwrap_err();
  assert_eq!(absent, format!("{ACTOR_CONTEXT} not found under {}", empty.path().display()));
  for path in [MANIFEST, HARNESS] {
    let incomplete = tree(CONTEXT, "", &[("a.rs", REAL)]);
    let file = incomplete.path().join(path);
    fs::remove_file(&file).unwrap();
    assert!(check(incomplete.path()).unwrap_err().starts_with(&format!("failed to read {}", file.display())));
  }
  let unknown = tree("pub struct ActorContext;", "mod b;", &[("a.rs", REAL)]);
  assert_eq!(check(unknown.path()).unwrap_err(), format!("no public ActorContext methods found in {ACTOR_CONTEXT}"));
  let binary = tree(CONTEXT, "mod b;", &[]);
  let file = binary.path().join(TESTKIT_TESTS).join("a.rs");
  fs::write(&file, [0xff]).unwrap();
  assert!(check(binary.path()).unwrap_err().starts_with(&format!("failed to read {}", file.display())));
}

#[test]
fn this_repository_has_a_test_for_every_method() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let report = inspect(&root).unwrap();
  assert_eq!(report.missing, [""; 0]);
}

#[test]
fn arguments_name_the_root_or_nothing() {
  let parse = |args: &[&str]| parse_args(&args.iter().map(ToString::to_string).collect::<Vec<_>>());
  assert_eq!(parse(&[]).as_deref(), Some(Path::new(".")));
  assert_eq!(parse(&["--root", "x"]).as_deref(), Some(Path::new("x")));
  assert_eq!(parse(&["--root=x"]).as_deref(), Some(Path::new("x")));
  for args in [&["--root"][..], &["--root", "--x"], &["x"], &["--base", "x"], &["--root", "x", "y"]] {
    assert_eq!(parse(args), None, "{args:?}");
  }
}
