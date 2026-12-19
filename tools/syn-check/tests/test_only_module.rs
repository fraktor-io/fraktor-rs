// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/test_only_module.qnt` through the CLI (#1780). Each state becomes a crate whose
//! `kernel/inner/leaf.rs` holds `use std`, loaded once per declaration of the state.
use std::{
  env, fs,
  path::Path,
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::rule_ids;

const RULE: &str = "cfg-std-forbid";
const LEAF: &str = "crates/pkg/src/kernel/inner/leaf.rs";

/// A model of the decision. The negative controls are broken models: the CLI must disagree with
/// each of them at the steps where its bug changes the verdict, so a checker with that bug fails.
#[derive(Clone, Copy, PartialEq)]
enum Model {
  Faithful,
  FirstDeclarationOnly,
  IgnoreEnclosingCfg,
  AnyTestAsTest,
}

impl Model {
  fn gated(self, gate: &str) -> bool {
    match (self, gate) {
      | (Self::IgnoreEnclosingCfg, "inline" | "innerInline") => false,
      | (Self::AnyTestAsTest, "anyTest") => true,
      | (_, gate) => matches!(gate, "item" | "inline" | "innerInline" | "file" | "hook" | "testMacro"),
    }
  }

  fn exempt(self, decls: &[&str]) -> bool {
    let considered = if self == Self::FirstDeclarationOnly { &decls[..decls.len().min(1)] } else { decls };
    let real = considered.iter().any(|gate| !matches!(*gate, "macro" | "testMacro"));
    real && considered.iter().all(|gate| self.gated(gate))
  }
}

/// Writes one declaration of `kernel/inner/leaf.rs`. The `file` and `hook` gates declare it from a
/// test file that `kernel/<name>.rs` loads with `#[path = "<name>_test.rs"] mod tests;`. Under
/// `file` the hook has no `cfg(test)` and the test file has `#![cfg(test)]`; under `hook`
/// `kernel.rs` declares `<name>.rs` and the `cfg(test)` is on the hook, so the exemption follows
/// the chain to the declaring file. `siblingPath` is a production `kernel/<name>.rs` with
/// `#[path = "inner/leaf.rs"] mod leaf;`. `pathLoaded` loads `kernel/inner/loaded<i>.rs` by `#[path]`,
/// and it declares `mod leaf;` next to itself; `parentPath` and `cfgAttrPath` reach the leaf by a
/// `#[path]` with `..` and by `cfg_attr(.., path = ..)`. Each
/// hooked test file also calls `noise!();`, which might expand to a `mod` item loading the other
/// test files of the directory; with two `hook` declarations those calls form a cycle that must
/// not make either file production code.
fn declare(src: &Path, kernel: &mut String, index: usize, gate: &str) {
  let inline = |attr: &str, inner: &str, item: &str| format!("{attr}mod inner {{\n{inner}{item}    mod leaf;\n}}\n");
  let test_file = |name: String, hook_attr: &str, file_attr: &str, extra: &str| {
    fs::write(src.join(format!("kernel/{name}.rs")), format!("{hook_attr}#[path = \"{name}_test.rs\"]\nmod tests;\n"))
      .unwrap();
    fs::write(src.join(format!("kernel/{name}_test.rs")), format!("{file_attr}{}{extra}", inline("", "", ""))).unwrap();
    String::new()
  };
  kernel.push_str(&match gate {
    | "item" => inline("", "", "    #[cfg(test)]\n"),
    | "inline" => inline("#[cfg(test)]\n", "", ""),
    | "innerInline" => inline("", "    #![cfg(test)]\n\n", ""),
    | "anyTest" => inline("#[cfg(any(test, feature = \"x\"))]\n", "", ""),
    | "macro" => "mod inner {\n    declare!();\n}\n".to_string(),
    | "none" => inline("", "", ""),
    | "file" => test_file(format!("gate{index}"), "", "#![cfg(test)]\n\n", ""),
    | "hook" => {
      format!("mod hook{index};\n{}", test_file(format!("hook{index}"), "#[cfg(test)]\n", "", "\nnoise!();\n"))
    },
    | "testMacro" => {
      let name = format!("speculative{index}");
      fs::write(
        src.join(format!("kernel/{name}.rs")),
        format!("#[cfg(test)]\n#[path = \"{name}_test.rs\"]\nmod tests;\n"),
      )
      .unwrap();
      fs::write(src.join(format!("kernel/{name}_test.rs")), "mod inner {\n    noise!();\n}\n").unwrap();
      format!("mod {name};\n")
    },
    | "siblingPath" => {
      fs::write(src.join(format!("kernel/sibling{index}.rs")), "#[path = \"inner/leaf.rs\"]\nmod leaf;\n").unwrap();
      format!("mod sibling{index};\n")
    },
    | "pathLoaded" => {
      fs::write(src.join(format!("kernel/inner/loaded{index}.rs")), "mod leaf;\n").unwrap();
      format!("#[path = \"kernel/inner/loaded{index}.rs\"]\nmod loaded{index};\n")
    },
    | "parentPath" => format!("#[path = \"kernel/../kernel/inner/leaf.rs\"]\nmod parent{index};\n"),
    | "cfgAttrPath" => format!("#[cfg_attr(all(), path = \"kernel/inner/leaf.rs\")]\nmod aliased{index};\n"),
    | other => panic!("unknown gate {other}"),
  });
}

/// Whether the CLI exempts the leaf of `decls` from `cfg-std-forbid`.
fn observe(decls: &[&str]) -> bool {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("test-only-module-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let src = root.join("crates/pkg/src");
  fs::create_dir_all(src.join("kernel/inner")).unwrap();
  fs::write(src.join("lib.rs"), "pub mod kernel;\n").unwrap();
  fs::write(root.join(LEAF), "use std::time::Duration;\n").unwrap();
  let mut kernel = String::new();
  for (index, gate) in decls.iter().enumerate() {
    declare(&src, &mut kernel, index, gate);
  }
  fs::write(src.join("kernel.rs"), kernel).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--format", "json", "--rules", RULE, "crates/pkg"])
    .output()
    .unwrap();
  fs::remove_dir_all(&root).unwrap();
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  assert_eq!(report["summary"]["parse_failures"], 0, "{report}");
  let findings = report["violations"].as_array().unwrap();
  for finding in findings {
    assert_eq!(finding["path"].as_str().unwrap().replace('\\', "/"), LEAF, "{finding}");
    assert_eq!((finding["rule"].as_str(), finding["line"].as_u64()), (Some(RULE), Some(1)), "{finding}");
  }
  assert_eq!(output.status.code(), Some(i32::from(!findings.is_empty())), "{output:?}");
  findings.is_empty()
}

/// The steps where the CLI disagrees with `model`. The faithful model must also agree with the
/// trace, which Quint produced.
fn replay(model: Model) -> Vec<(usize, &'static str)> {
  assert!(rule_ids().contains(&(RULE, true)));
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("test_only_module_traces.json")).unwrap();
  assert_eq!(traces.len(), 1);
  assert_eq!(traces[0].len(), 27);
  let mut differences = Vec::new();
  for (step, state) in traces[0].iter().enumerate() {
    let decls: Vec<&str> = state["decls"].as_array().unwrap().iter().map(|gate| gate.as_str().unwrap()).collect();
    assert_eq!(Value::Bool(Model::Faithful.exempt(&decls)), state["exempt"], "model at step {step}");
    if observe(&decls) != model.exempt(&decls) {
      differences.push((step, "exempt"));
    }
  }
  differences
}

#[test]
fn replay_test_only_module() {
  assert_eq!(replay(Model::Faithful), vec![]);
}

#[test]
fn catches_first_declaration_only() {
  assert_eq!(
    replay(Model::FirstDeclarationOnly),
    vec![
      (2, "exempt"),
      (8, "exempt"),
      (12, "exempt"),
      (14, "exempt"),
      (18, "exempt"),
      (20, "exempt"),
      (22, "exempt"),
      (24, "exempt"),
      (26, "exempt")
    ]
  );
}

#[test]
fn catches_ignored_enclosing_cfg() {
  assert_eq!(
    replay(Model::IgnoreEnclosingCfg),
    vec![(3, "exempt"), (4, "exempt"), (5, "exempt"), (19, "exempt"), (21, "exempt"), (23, "exempt"), (25, "exempt")]
  );
}

#[test]
fn catches_any_test_read_as_test() {
  assert_eq!(replay(Model::AnyTestAsTest), vec![(6, "exempt"), (8, "exempt"), (12, "exempt")]);
}
