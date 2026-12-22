// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, BTreeSet};

use check_domain::lean_layout::Directories;
use serde_json::{json, Value};

use super::{super::domain_primitives::lean_targets::parse_lean_target, faults, DIRECTORIES};

const GROUPED: Directories<'static> = Directories { product: "product", tooling: "tooling", examples: "examples" };
const FLAT: Directories<'static> = Directories { product: "", tooling: "", examples: "" };
const CORE_TIME: &str = "lean_lib «CoreTime» where\n  srcDir := \"product\"\n";

/// A target of `Name.lean` and `Name/*` in `src_dir`, with `extra` keys added or replaced.
fn target(name: &str, rust: &str, src_dir: &str, extra: Value) -> (String, Value) {
  let dir = format!("tools/lean/{src_dir}/{name}");
  let mut doc =
    json!({"rust_paths": [rust], "lean_paths": [format!("{dir}.lean"), format!("{dir}/*")], "src_dir": src_dir});
  for (key, value) in extra.as_object().unwrap() {
    doc[key] = value.clone();
  }
  (name.to_string(), doc)
}

fn check(targets: &[&(String, Value)], files: &[&str], lakefile: &str, dirs: Directories<'static>) -> Vec<String> {
  let targets: BTreeMap<_, _> = targets
    .iter()
    .map(|(name, doc)| (name.clone(), parse_lean_target("target.json", name, &doc.to_string()).unwrap()))
    .collect();
  let files: BTreeSet<_> = files.iter().map(|file| (*file).to_string()).collect();
  faults(&targets, &files, lakefile, dirs)
}

#[test]
fn a_target_lives_in_the_directory_of_its_rust_paths() {
  let ask = |src_dir| target("Ask", "crates/a/src/ask.rs", src_dir, json!({}));
  assert_eq!(check(&[&ask("product")], &[], "", GROUPED), [""; 0]);
  assert_eq!(check(&[&ask("tooling")], &[], "", GROUPED), [
    "tools/lean/targets/Ask.json: src_dir \"tooling\" is outside \"product\", the directory of its group"
  ]);
  assert_eq!(check(&[&ask("")], &[], "", GROUPED), [
    "tools/lean/targets/Ask.json: src_dir \"\" is outside \"product\", the directory of its group"
  ]);
  assert_eq!(check(&[&ask("")], &[], "", FLAT), [""; 0]);
}

/// With an empty or shared directory in the production table, a misplaced target would pass.
#[test]
fn the_production_table_separates_every_group() {
  let groups = [
    ("crates/a/src/x.rs", DIRECTORIES.product),
    ("tools/x/src/x.rs", DIRECTORIES.tooling),
    ("examples/src/x.rs", DIRECTORIES.examples),
  ];
  let directories = BTreeSet::from(groups.map(|(_, own)| own));
  assert_eq!(directories.len(), groups.len(), "two groups share a directory: {groups:?}");
  for (rust, own) in groups {
    for src_dir in ["", DIRECTORIES.product, DIRECTORIES.tooling, DIRECTORIES.examples] {
      let faults = check(&[&target("Ask", rust, src_dir, json!({}))], &[], "", DIRECTORIES);
      assert_eq!(faults.is_empty(), !own.is_empty() && src_dir == own, "{rust} in {src_dir:?}: {faults:?}");
    }
  }
}

#[test]
fn a_target_without_rust_paths_declares_its_group() {
  let wait = |extra: Value| {
    let mut keys = json!({"rust_paths": []});
    keys.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    check(&[&target("Wait", "", "product", keys)], &[], "", GROUPED)
  };
  assert_eq!(wait(json!({"group": "product"})), [""; 0]);
  assert_eq!(wait(json!({})), [
    "tools/lean/targets/Wait.json: rust_paths is empty; declare \"group\": \"product\", \"tooling\" or \"examples\""
  ]);
  let unknown = "tools/lean/targets/Wait.json: group must be \"product\", \"tooling\" or \"examples\"";
  assert_eq!(wait(json!({"group": "prodcut"})), [unknown]);
  assert_eq!(wait(json!({"group": 1})), [unknown]);
  assert_eq!(wait(json!({"group": "tooling"})), [
    "tools/lean/targets/Wait.json: src_dir \"product\" is outside \"tooling\", the directory of its group"
  ]);
}

#[test]
fn rust_paths_name_one_group_and_decide_it_alone() {
  let mixed = target("Mix", "", "tooling", json!({"rust_paths": ["tools/x/src/*", "crates/a/src/x.rs"]}));
  assert_eq!(check(&[&mixed], &[], "", GROUPED), [
    "tools/lean/targets/Mix.json: rust_paths names more than one of crates/, examples/ and tools"
  ]);
  let twice = target("Two", "tools/x/src/*", "tooling", json!({"group": "tooling"}));
  assert_eq!(check(&[&twice], &[], "", GROUPED), [
    "tools/lean/targets/Two.json: rust_paths already decides the group; remove \"group\""
  ]);
}

/// Before #2224 a target with a `src_dir` owned every `lean_paths` entry under it. In a directory
/// that several targets share, that counts the files of other targets as its own.
#[test]
fn a_target_does_not_own_the_files_of_others_in_a_shared_directory() {
  let base = target("Base", "crates/a/src/base.rs", "product", json!({}));
  let user = target(
    "User",
    "crates/a/src/user.rs",
    "product",
    json!({
      "lean_paths": ["tools/lean/product/User.lean", "tools/lean/product/User/*", "tools/lean/product/Base/Types.lean"]
    }),
  );
  let files = ["tools/lean/product/Base/Types.lean", "tools/lean/product/User/Proofs.lean"];
  let old_owners = |file: &str| {
    [&base, &user]
      .into_iter()
      .filter(|(_, doc)| {
        let src_dir = format!("tools/lean/{}", doc["src_dir"].as_str().unwrap());
        let own = doc["lean_paths"].as_array().unwrap().iter().map(|path| path.as_str().unwrap());
        own.filter(|path| path.starts_with(&src_dir)).any(|path| file.starts_with(path.trim_end_matches('*')))
      })
      .count()
  };
  assert_eq!(files.map(old_owners), [2, 1], "the old rule counts Base/Types.lean twice");
  assert_eq!(check(&[&base, &user], &files, "", GROUPED), [""; 0]);
}

#[test]
fn a_target_does_not_own_the_files_of_a_longer_name() {
  let registry = target("CircuitBreakerRegistry", "crates/a/src/registry.rs", "product", json!({}));
  let types = "tools/lean/product/CircuitBreakerRegistry/Types.lean";
  let own = ["tools/lean/product/CircuitBreaker.lean", "tools/lean/product/CircuitBreaker/*", types];
  let breaker = target("CircuitBreaker", "crates/a/src/breaker.rs", "product", json!({"lean_paths": own}));
  let files = ["tools/lean/product/CircuitBreaker.lean", "tools/lean/product/CircuitBreaker/Proofs.lean", types];
  assert_eq!(check(&[&breaker, &registry], &files, "", GROUPED), [""; 0]);
}

#[test]
fn a_target_owns_a_whole_directory_only_by_listing_it() {
  let ledger =
    target("Ledger", "tools/x/src/*", "tooling/ledger", json!({"lean_paths": ["tools/lean/tooling/ledger/*"]}));
  assert_eq!(check(&[&ledger], &["tools/lean/tooling/ledger/Axioms.lean"], "", GROUPED), [""; 0]);
}

#[test]
fn a_lean_file_has_exactly_one_owner() {
  let ask = target("Ask", "crates/a/src/ask.rs", "product", json!({}));
  let copy = target(
    "Copy",
    "crates/a/src/ask.rs",
    "product",
    json!({"roots": ["Ask"], "lean_paths": ["tools/lean/product/Ask/*"]}),
  );
  let proofs = "tools/lean/product/Ask/Proofs.lean";
  assert_eq!(check(&[&ask], &[proofs, "tools/lean/lakefile.lean", "tools/lean/README.md"], "", GROUPED), [""; 0]);
  assert_eq!(check(&[&ask], &["tools/lean/product/Stray.lean"], CORE_TIME, GROUPED), [
    "tools/lean/product/Stray.lean: no target in tools/lean/targets/ owns this file"
  ]);
  assert_eq!(check(&[&ask, &copy], &[proofs], "", GROUPED), [
    "tools/lean/product/Ask/Proofs.lean: more than one target owns this file: Ask, Copy"
  ]);
}

#[test]
fn a_library_root_without_a_target_is_shared_only_when_listed() {
  let core = "tools/lean/product/CoreTime.lean";
  let user = target(
    "User",
    "crates/a/src/user.rs",
    "product",
    json!({
      "lean_paths": ["tools/lean/product/User.lean", core]
    }),
  );
  let other = target("Other", "crates/a/src/other.rs", "product", json!({}));
  assert_eq!(check(&[&user], &[core], CORE_TIME, GROUPED), [""; 0]);
  assert_eq!(check(&[&other], &[core], CORE_TIME, GROUPED), [
    "tools/lean/product/CoreTime.lean: no target lists this shared file in lean_paths, so a change to it selects none"
  ]);
  let unowned = "tools/lean/product/CoreTime.lean: no target in tools/lean/targets/ owns this file";
  assert_eq!(check(&[&user], &[core], "", GROUPED), [unowned], "listed, but not a declared library");
  assert_eq!(check(&[&user], &[core], "lean_lib «CoreTime» {}\n", GROUPED), [unowned], "a root elsewhere");
  let own_roots = [
    "lean_lib «CoreTime» where\n  srcDir := \"product\"\n  roots := #[`Else]\n",
    "lean_lib «CoreTime» where\n  srcDir := \"product\"\n\n  roots := #[`Else]\n",
    "lean_lib «CoreTime» where\n  srcDir := \"product\"\n\troots := #[`Else]\n",
    "lean_lib «CoreTime» where\n  srcDir := \"product\"\n-- note\n  roots := #[`Else]\n",
    "lean_lib «CoreTime» where\n  srcDir := \"product\"\n/- note -/\n  roots := #[`Else]\n",
    "lean_lib «CoreTime» where\n  srcDir := \"product\"\n/- note\n-/\n  roots := #[`Else]\n",
    "lean_lib «CoreTime» where srcDir := \"product\"; roots := #[`Else]\n",
    "lean_lib «CoreTime» { srcDir := \"product\", roots := #[`Else] }\n",
  ];
  for lakefile in own_roots {
    assert_eq!(check(&[&user], &[core], lakefile, GROUPED), [unowned], "{lakefile}");
  }
  for lakefile in [format!("/-\n{CORE_TIME}-/\n"), format!("/- /- note -/\n{CORE_TIME}-/\n")] {
    assert_eq!(check(&[&user], &[core], &lakefile, GROUPED), [unowned], "commented out: {lakefile}");
  }
  let next_command = format!("{CORE_TIME}-- note\n\n/-! The other libraries. -/\nopen Lean in\n");
  assert_eq!(check(&[&user], &[core], &next_command, GROUPED), [""; 0]);
  let flat_core = "tools/lean/CoreTime.lean";
  let flat_user = target("User", "crates/a/src/user.rs", "product", json!({"lean_paths": [flat_core]}));
  assert_eq!(check(&[&flat_user], &[flat_core], "lean_lib «CoreTime» {}\n", GROUPED), [""; 0]);
  assert_eq!(check(&[&flat_user], &[flat_core], "lean_lib «CoreTime» { roots := #[`Else] }\n", GROUPED), [
    "tools/lean/CoreTime.lean: no target in tools/lean/targets/ owns this file"
  ]);
}
