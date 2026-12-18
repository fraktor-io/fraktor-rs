// SPDX-License-Identifier: Apache-2.0
//! `xtask mbt-manifest` (#1325) rejects an MBT registration whose manifest does
//! not compile its replay source, and accepts the package layouts the registry
//! uses: a nested package's test module, a `[[test]] path` declared by an
//! enclosing manifest, and a library that loads sources from outside its
//! package through `#[path]`.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};

use workflow_verify::xtask_cli;

/// `tools/xtask` before #1325: a workspace root package with an explicit
/// `[[test]]`, enclosing the `xtask` package whose `pr_readiness` test holds
/// the `support::delivery` replay module.
const NESTED: &[(&str, &str)] = &[
  ("tools/Cargo.toml", "[workspace]\nmembers = [\"inner\"]\n\n[package]\nname = \"outer\"\n\n[[test]]\nname = \"routing_mbt\"\npath = \"inner/tests/routing_mbt.rs\"\n"),
  ("tools/inner/Cargo.toml", "[package]\nname = \"inner\"\n"),
  ("tools/inner/tests/routing_mbt.rs", "#[test]\nfn replays_routing() {}\n"),
  ("tools/inner/tests/pr_readiness.rs", "mod support;\n"),
  ("tools/inner/tests/support/mod.rs", "pub mod delivery;\n"),
  ("tools/inner/tests/support/delivery.rs", "#[test]\nfn replays_late_overwrite() {}\n"),
];

/// `tools/kernel-source-tests`: the library loads a crate's source tree from
/// outside the package, and that tree loads its test module through `#[path]`.
const BORROWED: &[(&str, &str)] = &[
  ("tools/borrow/Cargo.toml", "[package]\nname = \"borrow-tests\"\n\n[lib]\npath = \"src/lib.rs\"\n"),
  ("tools/borrow/src/lib.rs", "#[path = \"../../../crates/kernel/src\"]\nmod kernel_crate {\n  pub mod kernel;\n}\n"),
  ("crates/kernel/Cargo.toml", "[package]\nname = \"kernel\"\n"),
  ("crates/kernel/src/kernel.rs", "pub mod actor;\n"),
  ("crates/kernel/src/kernel/actor.rs", "#[cfg(test)]\n#[path = \"actor/actor_value_test.rs\"]\nmod tests;\n"),
  ("crates/kernel/src/kernel/actor/actor_value_test.rs", "mod address_mbt_test;\n"),
  ("crates/kernel/src/kernel/actor/address_mbt_test.rs", "#[test]\nfn replays() {}\n"),
];

/// Cargo's own target rules: a hyphenated `[[test]]` name, a pathless `[[bin]]`
/// named after the package (rooted at `src/main.rs`), and `autotests = false`,
/// which leaves an undeclared `tests/hidden.rs` outside every target.
const CARGO_RULES: &[(&str, &str)] = &[
  (
    "tools/tool/Cargo.toml",
    "[package]\nname = \"replay-tool\"\nautotests = false\n\n[[bin]]\nname = \"replay-tool\"\n\n[[test]]\nname = \
     \"my-replay\"\npath = \"outside/my_replay.rs\"\n",
  ),
  ("tools/tool/src/main.rs", "mod checks;\nfn main() {}\n"),
  ("tools/tool/src/checks.rs", "#[test]\nfn replays() {}\n"),
  ("tools/tool/outside/my_replay.rs", "#[test]\nfn replays() {}\n"),
  ("tools/tool/tests/hidden.rs", "#[test]\nfn replays() {}\n"),
];

fn registration(manifest: &str, target: &str, test: &str, source: &str) -> String {
  serde_json::json!({"manifest": manifest, "target": target, "test": test, "source": source}).to_string()
}

fn run(files: &[(&str, &str)], registrations: &[String]) -> (bool, String) {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf = env::temp_dir().join(format!("mbt-manifest-{}-{}", id(), RUNS.fetch_add(1, Ordering::SeqCst)));
  for (path, text) in files {
    let file = root.join(path);
    fs::create_dir_all(file.parent().unwrap_or(Path::new(""))).unwrap();
    fs::write(file, text).unwrap();
  }
  fs::create_dir_all(root.join("mbt-replays")).unwrap();
  for (index, entry) in registrations.iter().enumerate() {
    fs::write(root.join(format!("mbt-replays/case-{index}.json")), entry).unwrap();
  }
  let out = xtask_cli().args(["mbt-manifest"]).arg(&root).output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  (out.status.success(), String::from_utf8(out.stderr).unwrap())
}

#[test]
fn rejects_the_enclosing_workspace_manifest_fixed_by_1325() {
  let delivery = "tools/inner/tests/support/delivery.rs";
  let (ok, stderr) = run(NESTED, &[registration(
    "tools/Cargo.toml",
    "pr_readiness",
    "support::delivery::replays_late_overwrite",
    delivery,
  )]);
  assert!(!ok);
  let lines: Vec<_> = stderr.lines().collect();
  assert_eq!(lines[0], "mbt-replays/case-0.json: manifest `tools/Cargo.toml` has no target `pr_readiness`", "{stderr}");
  assert!(
    lines[1].starts_with("1 MBT registration(s) name a manifest that does not compile their replay source"),
    "{stderr}"
  );
}

#[test]
fn rejects_a_manifest_whose_target_reaches_another_file() {
  let (ok, stderr) = run(NESTED, &[registration(
    "tools/Cargo.toml",
    "routing_mbt",
    "replays_routing",
    "tools/inner/tests/support/delivery.rs",
  )]);
  assert!(!ok);
  assert!(
    stderr.starts_with(
      "mbt-replays/case-0.json: manifest `tools/Cargo.toml` resolves `replays_routing` in target `routing_mbt` to \
       `tools/inner/tests/routing_mbt.rs`, not the registered source `tools/inner/tests/support/delivery.rs`\n"
    ),
    "{stderr}"
  );
}

#[test]
fn rejects_a_test_path_with_a_missing_module() {
  let (ok, stderr) = run(NESTED, &[registration(
    "tools/inner/Cargo.toml",
    "pr_readiness",
    "support::retry::replays_every_retry_action",
    "tools/inner/tests/support/retry.rs",
  )]);
  assert!(!ok);
  assert!(
    stderr.contains(
      "manifest `tools/inner/Cargo.toml` has no module `retry` of `support::retry::replays_every_retry_action`"
    ),
    "{stderr}"
  );
}

#[test]
fn accepts_the_owning_package_and_an_enclosing_test_path() {
  let (ok, stderr) = run(NESTED, &[
    registration(
      "tools/inner/Cargo.toml",
      "pr_readiness",
      "support::delivery::replays_late_overwrite",
      "tools/inner/tests/support/delivery.rs",
    ),
    registration("tools/Cargo.toml", "routing_mbt", "replays_routing", "tools/inner/tests/routing_mbt.rs"),
  ]);
  assert!(ok, "{stderr}");
}

#[test]
fn accepts_sources_loaded_from_outside_the_package() {
  let (ok, stderr) = run(BORROWED, &[registration(
    "tools/borrow/Cargo.toml",
    "borrow_tests",
    "kernel_crate::kernel::actor::tests::address_mbt_test::replays",
    "crates/kernel/src/kernel/actor/address_mbt_test.rs",
  )]);
  assert!(ok, "{stderr}");
}

#[test]
fn follows_cargo_target_names_layout_and_discovery() {
  let manifest = "tools/tool/Cargo.toml";
  let (ok, stderr) = run(CARGO_RULES, &[
    registration(manifest, "my-replay", "replays", "tools/tool/outside/my_replay.rs"),
    registration(manifest, "replay-tool", "checks::replays", "tools/tool/src/checks.rs"),
  ]);
  assert!(ok, "{stderr}");
  let (ok, stderr) = run(CARGO_RULES, &[
    registration(manifest, "my_replay", "replays", "tools/tool/outside/my_replay.rs"),
    registration(manifest, "hidden", "replays", "tools/tool/tests/hidden.rs"),
  ]);
  assert!(!ok);
  let lines: Vec<_> = stderr.lines().collect();
  assert_eq!(
    lines[0], "mbt-replays/case-0.json: manifest `tools/tool/Cargo.toml` has no target `my_replay`",
    "{stderr}"
  );
  assert_eq!(lines[1], "mbt-replays/case-1.json: manifest `tools/tool/Cargo.toml` has no target `hidden`", "{stderr}");
}
