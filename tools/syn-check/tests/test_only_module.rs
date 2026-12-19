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
    let real = considered.iter().any(|gate| {
      !matches!(
        *gate,
        "macro"
          | "testMacro"
          | "deepMacro"
          | "includeMacro"
          | "fnBodyPath"
          | "fnBodyMacro"
          | "attrMacro"
          | "siblingMacro"
      )
    });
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
    | "deepMacro" => "declare!();\n".to_string(),
    | "includeMacro" => format!("include!(\"kernel/generated{index}.rs\");\n"),
    | "fnBodyPath" => format!("fn body{index}() {{\n    #[path = \"kernel/inner/leaf.rs\"]\n    mod leaf;\n}}\n"),
    | "fnBodyMacro" => format!("fn body{index}() {{\n    declare!();\n}}\n"),
    | "attrMacro" => format!("#[declare_attr]\nfn attributed{index}() {{}}\n"),
    | "siblingMacro" => {
      fs::write(src.join(format!("kernel/expanding{index}.rs")), "declare!();\n").unwrap();
      format!("mod expanding{index};\n")
    },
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
  assert_eq!(traces.iter().map(Vec::len).collect::<Vec<_>>(), vec![27, 13]);
  let mut differences = Vec::new();
  for (step, state) in traces.iter().flatten().enumerate() {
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
  let steps = [2, 8, 12, 14, 18, 20, 22, 24, 26, 29, 31, 33, 35, 37, 39];
  assert_eq!(replay(Model::FirstDeclarationOnly), steps.map(|step| (step, "exempt")).to_vec());
}

#[test]
fn catches_ignored_enclosing_cfg() {
  let steps = [3, 4, 5, 19, 21, 23, 25, 28, 30, 32, 34, 36, 38];
  assert_eq!(replay(Model::IgnoreEnclosingCfg), steps.map(|step| (step, "exempt")).to_vec());
}

#[test]
fn catches_any_test_read_as_test() {
  assert_eq!(replay(Model::AnyTestAsTest), vec![(6, "exempt"), (8, "exempt"), (12, "exempt")]);
}

// A directory of hooked test files whose macro calls may each declare the others must not make the
// chain walk every order of them (#1780): with 9 such files an earlier version ran for minutes.
#[test]
fn many_hooked_test_files_with_macros_finish_quickly() {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<u64>().ok()).unwrap_or(1);
  let root = env::temp_dir().join(format!("test-only-module-many-{}", std::process::id()));
  let kernel = root.join("crates/pkg/src/kernel");
  fs::create_dir_all(&kernel).unwrap();
  fs::write(root.join("crates/pkg/src/lib.rs"), "pub mod kernel;\n").unwrap();
  let mut modules = String::new();
  for index in 0..16 {
    modules.push_str(&format!("mod t{index};\n"));
    fs::write(
      kernel.join(format!("t{index}.rs")),
      format!("#[cfg(test)]\n#[path = \"t{index}_test.rs\"]\nmod tests;\n"),
    )
    .unwrap();
    fs::write(kernel.join(format!("t{index}_test.rs")), "noise!();\n\nuse std::time::Duration;\n").unwrap();
  }
  fs::write(root.join("crates/pkg/src/kernel.rs"), modules).unwrap();
  let started = std::time::Instant::now();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--format", "json", "--rules", RULE, "crates/pkg"])
    .output()
    .unwrap();
  let elapsed = started.elapsed();
  fs::remove_dir_all(&root).unwrap();
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  assert_eq!(report["summary"]["violations"], 0, "{report}");
  assert!(elapsed < std::time::Duration::from_secs(30 * factor), "16 hooked test files took {elapsed:?}");
}
