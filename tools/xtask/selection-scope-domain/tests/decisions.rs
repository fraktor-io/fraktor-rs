// SPDX-License-Identifier: Apache-2.0
use selection_scope_domain::{
  is_global_scope_trigger, is_reverse_dep_closed, merge_group_scope_decision, propagate_reverse_dep, Change,
  MergeGroupDiff, MergeGroupScope,
};

#[test]
fn verdict_marks_docs_only_only_when_non_empty_and_all_docs() {
  for changed in [false, true] {
    for docs in [false, true] {
      let v = selection_scope_domain::verdict(Change { changed, docs });
      assert_eq!(v.docs_only, changed && docs);
      assert_eq!(v.code(), if changed && docs { "docs-only" } else { "regular" });
    }
  }
}

#[test]
fn merge_group_scope_decision_is_fail_closed_across_all_inputs() {
  for diff_readable in [false, true] {
    for has_changes in [false, true] {
      for all_crate_paths in [false, true] {
        let diff = MergeGroupDiff { diff_readable, has_changes, all_crate_paths };
        let expected = if diff_readable && has_changes && all_crate_paths {
          MergeGroupScope::Selected
        } else {
          MergeGroupScope::FullWorkspace
        };
        assert_eq!(diff.scope_decision(), expected, "{diff:?}");
        assert_eq!(merge_group_scope_decision(diff), expected, "{diff:?}");
        assert_eq!(expected.code(), if expected == MergeGroupScope::Selected { "selected" } else { "full" });
      }
    }
  }
}

#[test]
fn reverse_dep_propagation_is_monotone_and_restores_closure() {
  for pkg_selected in [false, true] {
    for dep_selected in [false, true] {
      let next = propagate_reverse_dep(pkg_selected, dep_selected);
      assert_eq!(next, pkg_selected || dep_selected);
      if pkg_selected {
        assert!(next, "already-selected package must stay selected");
      }
      assert!(
        is_reverse_dep_closed(next, dep_selected),
        "propagation must satisfy closure for ({pkg_selected}, {dep_selected})"
      );
      assert_eq!(is_reverse_dep_closed(pkg_selected, dep_selected), !dep_selected || pkg_selected);
    }
  }
}

#[test]
fn global_scope_trigger_rejects_root_workflow_script_tool_empty_and_outside_crate_paths() {
  let global_triggers = [
    "",
    "Cargo.toml",
    "Cargo.lock",
    "Makefile.toml",
    "deny.toml",
    "rust-toolchain.toml",
    ".github/workflows/ci.yml",
    ".github/actions/workspace-rust/action.yml",
    "scripts/select_pr_ci_jobs.py",
    "tools/xtask/xtask/src/main.rs",
    "docs/guides/testing-and-verification.md",
    "README.md",
    "examples/Cargo.toml",
  ];
  for path in global_triggers {
    assert!(is_global_scope_trigger(path), "{path:?} must trigger full workspace");
  }
  let crate_paths = [
    "crates/fraktor-actor/src/lib.rs",
    "crates/fraktor-actor-kernel/src/kernel/executor/actor_cell.rs",
    "crates/fraktor-config-domain/Cargo.toml",
  ];
  for path in crate_paths {
    assert!(!is_global_scope_trigger(path), "{path:?} should stay crate-scoped");
  }
}
