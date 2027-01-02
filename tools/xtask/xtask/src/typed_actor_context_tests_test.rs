// SPDX-License-Identifier: Apache-2.0
//! Tests of `xtask typed-actor-context-tests` on small trees and on this repository (#2039, #2164).

use std::{fs, path::Path};

use tempfile::{tempdir, TempDir};

use super::{check, inspect, parse_args, ACTOR_CONTEXT, TESTKIT_CRATE, TESTKIT_TESTS};

const CONTEXT: &str = "pub trait ActorContext<T: 'static> {\n  fn self_ref(&self);\n  fn spawn_child(&mut self);\n}\n\
                       impl<T: 'static> dyn ActorContext<T> + '_ {\n  pub fn spawn(&mut self) {\n    \
                       self.spawn_child();\n  }\n}\n";
const AUTOMATIC: &str = "[package]\nname = \"fraktor-testkit-typed\"\n";
const HARNESS: &str = "[package]\nautotests = false\n\n[[test]]\nname = \"all\"\npath = \"tests/all.rs\"\n";
const REAL: &str =
  "#[test]\nfn real() {\n  let kit = ActorTestKit::new(\"Real\");\n  kit.spawn(Behaviors::receive(|ctx, _: \
                    ()| {\n    ctx.self_ref();\n    ctx.spawn();\n    Behaviors::same()\n  }));\n}\n";

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn tree(context: &str, manifest: &str, tests: &[(&str, &str)]) -> TempDir {
  let tree = tempdir().unwrap();
  write(tree.path(), ACTOR_CONTEXT, context);
  write(tree.path(), &format!("{TESTKIT_CRATE}/Cargo.toml"), manifest);
  for (name, text) in tests {
    write(tree.path(), &format!("{TESTKIT_TESTS}/{name}"), text);
  }
  tree
}

fn missing(context: &str, manifest: &str, tests: &[(&str, &str)]) -> Vec<String> {
  inspect(tree(context, manifest, tests).path()).unwrap().missing
}

#[test]
fn a_method_without_a_test_is_missing() {
  assert_eq!(missing(CONTEXT, AUTOMATIC, &[("a.rs", REAL)]), [""; 0]);
  let of_trait = CONTEXT.replace("fn self_ref(&self);", "fn self_ref(&self);\n  fn untested(&mut self);");
  assert_eq!(missing(&of_trait, AUTOMATIC, &[("a.rs", REAL)]), ["untested"]);
  let of_dyn = of_trait.replace("pub fn spawn", "pub fn pipe(&self) { self.untested() }\n  pub fn spawn");
  assert_eq!(missing(&of_dyn, AUTOMATIC, &[("a.rs", REAL)]), ["pipe"]);
  let halves = [("a.rs", &*REAL.replace("ctx.spawn();", "")), ("b.rs", &*REAL.replace("ctx.self_ref();", ""))];
  assert_eq!(missing(CONTEXT, AUTOMATIC, &halves), [""; 0]);
  assert_eq!(missing(CONTEXT, AUTOMATIC, &halves[..1]), ["spawn"]);
}

#[test]
fn only_the_files_that_cargo_builds_count() {
  let all = ["self_ref", "spawn"];
  assert_eq!(missing(CONTEXT, AUTOMATIC, &[("suite/main.rs", REAL)]), [""; 0]);
  assert_eq!(missing(CONTEXT, AUTOMATIC, &[("suite/other.rs", REAL)]), all);
  assert_eq!(missing(CONTEXT, HARNESS, &[("all.rs", ""), ("other.rs", REAL)]), all);
  assert_eq!(missing(CONTEXT, HARNESS, &[("all.rs", "// mod other;"), ("other.rs", REAL)]), all);
  assert_eq!(missing(CONTEXT, HARNESS, &[("all.rs", "mod other;"), ("other.rs", REAL)]), [""; 0]);

  let without_manifest = tree(CONTEXT, AUTOMATIC, &[("suite/other.rs", REAL)]);
  fs::remove_file(without_manifest.path().join(TESTKIT_CRATE).join("Cargo.toml")).unwrap();
  assert_eq!(inspect(without_manifest.path()).unwrap().missing, [""; 0]);
}

#[test]
fn modules_are_found_where_rust_looks_for_them() {
  let moved = "#[path = \"x\"]\nmod inline { mod leaf; }";
  let dot = "#[path = \".\"]\nmod suite { mod child; }";
  for (files, found) in [
    (&[("all.rs", "mod suite;"), ("suite/mod.rs", "mod child;"), ("suite/child.rs", REAL)][..], true),
    (&[("all.rs", "mod suite;"), ("suite.rs", "mod child;"), ("suite/child.rs", REAL)], true),
    (&[("all.rs", "mod suite;"), ("suite.rs", "mod child;"), ("child.rs", REAL)], false),
    (&[("all.rs", "mod suite { mod child; }"), ("suite/child.rs", REAL)], true),
    (&[("all.rs", "mod suite { mod child; }"), ("child.rs", REAL)], false),
    (&[("all.rs", "mod a { pub mod b { mod leaf; } }"), ("a/b/leaf.rs", REAL)], true),
    (&[("all.rs", dot), ("child.rs", REAL)], true),
    (&[("all.rs", dot), ("suite/child.rs", REAL)], false),
    (&[("all.rs", "mod sub;"), ("sub.rs", moved), ("x/leaf.rs", REAL)], true),
    (&[("all.rs", "mod sub;"), ("sub.rs", moved), ("sub/x/leaf.rs", REAL)], false),
    (&[("all.rs", "#[cfg(any())]\nmod suite;"), ("suite.rs", REAL)], false),
    (&[("all.rs", "#[cfg(test)]\nmod suite;"), ("suite.rs", REAL)], true),
    (&[("all.rs", "mod suite;"), ("suite.rs", "#![cfg(any())]\nmod child;"), ("suite/child.rs", REAL)], false),
    (&[("all.rs", "mod suite;"), ("suite.rs", "#[path = \"..\"] mod up { mod tests; }\nmod all;")], false),
  ] {
    assert_eq!(missing(CONTEXT, HARNESS, files).is_empty(), found, "{files:?}");
  }
}

#[test]
fn carriage_returns_change_nothing() {
  let windows = |text: &str| text.replace('\n', "\r\n");
  let test = windows(&REAL.replace("ctx.spawn();", "// note\n    ctx.spawn();"));
  assert_eq!(missing(&windows(CONTEXT), &windows(AUTOMATIC), &[("a.rs", &test)]), [""; 0]);
}

#[test]
fn a_tree_that_cannot_be_read_is_an_error() {
  let empty = tempdir().unwrap();
  let absent = check(empty.path()).unwrap_err();
  assert_eq!(absent, format!("{ACTOR_CONTEXT} not found under {}", empty.path().display()));
  let unknown = tree("pub struct ActorContext;", AUTOMATIC, &[("a.rs", REAL)]);
  assert_eq!(check(unknown.path()).unwrap_err(), format!("no public ActorContext methods found in {ACTOR_CONTEXT}"));
  let binary = tree(CONTEXT, AUTOMATIC, &[]);
  let file = binary.path().join(TESTKIT_TESTS).join("a.rs");
  fs::create_dir_all(file.parent().unwrap()).unwrap();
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
