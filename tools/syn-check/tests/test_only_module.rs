// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/test_only_module.qnt` through `syn_check::run` (#1780). Each state becomes a
//! crate whose `kernel/inner/leaf.rs` holds `use std`, loaded once per declaration of the state.
use std::{
  env, fs,
  path::Path,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::{layout::Layout, options::Options};

const LEAF: &str = "crates/pkg/src/kernel/inner/leaf.rs";

#[derive(Clone, Copy, PartialEq)]
enum View {
  Faithful,
  FirstDeclarationOnly,
  IgnoreEnclosingCfg,
  AnyTestAsTest,
}

/// How a checker with the bug of `view` would see a declaration.
fn seen_as(gate: &str, view: View) -> &str {
  match (view, gate) {
    | (View::IgnoreEnclosingCfg, "inline" | "innerInline") => "none",
    | (View::AnyTestAsTest, "anyTest") => "inline",
    | _ => gate,
  }
}

/// Writes one declaration of `kernel/inner/leaf.rs`. A `file` gate is a test file loaded by a
/// sibling hook without `cfg(test)`, so only its own `#![cfg(test)]` gates the declaration.
fn declare(src: &Path, kernel: &mut String, index: usize, gate: &str) {
  let inline = |attr: &str, inner: &str, item: &str| format!("{attr}mod inner {{\n{inner}{item}    mod leaf;\n}}\n");
  kernel.push_str(&match gate {
    | "item" => inline("", "", "    #[cfg(test)]\n"),
    | "inline" => inline("#[cfg(test)]\n", "", ""),
    | "innerInline" => inline("", "    #![cfg(test)]\n\n", ""),
    | "anyTest" => inline("#[cfg(any(test, feature = \"x\"))]\n", "", ""),
    | "none" => inline("", "", ""),
    | "file" => {
      fs::write(src.join(format!("kernel/gate{index}.rs")), format!("#[path = \"gate{index}_test.rs\"]\nmod tests;\n"))
        .unwrap();
      fs::write(src.join(format!("kernel/gate{index}_test.rs")), format!("#![cfg(test)]\n\n{}", inline("", "", "")))
        .unwrap();
      String::new()
    },
    | other => panic!("unknown gate {other}"),
  });
}

/// Whether `syn_check::run` exempts the leaf of `state` from `cfg-std-forbid`.
fn observe(state: &Value, view: View) -> bool {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("test-only-module-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let src = root.join("crates/pkg/src");
  fs::create_dir_all(src.join("kernel/inner")).unwrap();
  fs::write(src.join("lib.rs"), "pub mod kernel;\n").unwrap();
  fs::write(root.join(LEAF), "use std::time::Duration;\n").unwrap();
  let decls = state["decls"].as_array().unwrap();
  let taken = if view == View::FirstDeclarationOnly { decls.len().min(1) } else { decls.len() };
  let mut kernel = String::new();
  for (index, gate) in decls[..taken].iter().enumerate() {
    declare(&src, &mut kernel, index, seen_as(gate.as_str().unwrap(), view));
  }
  fs::write(src.join("kernel.rs"), kernel).unwrap();
  let options = Options { layout: Layout::Ng, rules: Some(vec!["cfg-std-forbid".to_string()]) };
  let report = syn_check::run(&[root.join("crates/pkg")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  for violation in &report.violations {
    assert_eq!((violation.path.clone(), violation.position.line), (root.join(LEAF), 1), "{}", violation.message);
  }
  report.violations.is_empty()
}

fn replay(view: View) -> Vec<(usize, &'static str)> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("test_only_module_traces.json")).unwrap();
  assert_eq!(traces.len(), 1);
  assert_eq!(traces[0].len(), 11);
  let mut differences = Vec::new();
  for (step, state) in traces[0].iter().enumerate() {
    if serde_json::Value::Bool(observe(state, view)) != state["exempt"] {
      differences.push((step, "exempt"));
    }
  }
  differences
}

#[test]
fn replay_test_only_module() {
  assert_eq!(replay(View::Faithful), vec![]);
}

#[test]
fn catches_first_declaration_only() {
  assert_eq!(replay(View::FirstDeclarationOnly), vec![(2, "exempt"), (8, "exempt")]);
}

#[test]
fn catches_ignored_enclosing_cfg() {
  assert_eq!(replay(View::IgnoreEnclosingCfg), vec![(3, "exempt"), (4, "exempt"), (5, "exempt")]);
}

#[test]
fn catches_any_test_read_as_test() {
  assert_eq!(replay(View::AnyTestAsTest), vec![(6, "exempt"), (8, "exempt")]);
}
