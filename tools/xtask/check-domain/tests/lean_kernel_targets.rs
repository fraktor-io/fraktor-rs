// SPDX-License-Identifier: Apache-2.0
//! Tests of the decisions of `xtask lean-kernel-targets` (#3844, #2164). The Lean target
//! `LeanKernelTargets` proves the verdicts. These tests cover the text that it does not extract.

use check_domain::lean_kernel_targets::{
  extracted_kernel_crates, is_issue, is_kernel_path, is_rename, is_sorted_and_distinct, renames, row_change, row_fault,
  source_fault, AtBase, BaselineList, Entry, History, Kinship, ListedPath, Row, RowChange, RowFault, SourceFault,
};

const LEFT: History = History { base: Entry::File, tree: Entry::Absent };
const CAME: History = History { base: Entry::Absent, tree: Entry::File };

#[test]
fn a_path_is_in_the_kernel_when_it_starts_with_a_kernel_crate() {
  for path in [
    "crates/actor/kernel",
    "crates/actor/kernel/",
    "./crates//actor/kernel/src/a.rs",
    "crates/actor/domain/../kernel/src/a.rs",
    "crates/*/kernel/src/*",
  ] {
    assert!(is_kernel_path(path), "{path}");
  }
  for path in [
    "",
    "/",
    "crates",
    "crates/kernel",
    "crates/actor",
    "crates/actor/kernel-notes.md",
    "crates/actor/kernel/../domain/a.rs",
    "crates/x/domain/src/kernel/a.rs",
    "tools/kernel/*",
    "tools/crates/actor/kernel",
    "/crates/actor/kernel",
    "../crates/actor/kernel",
  ] {
    assert!(!is_kernel_path(path), "{path}");
  }
}

fn crates(crate_dir: &str, cargo_args: &[&str]) -> Vec<String> {
  let cargo_args: Vec<String> = cargo_args.iter().map(ToString::to_string).collect();
  extracted_kernel_crates(crate_dir, &cargo_args).into_iter().collect()
}

#[test]
fn the_crate_directory_and_the_arguments_of_cargo_select_kernel_crates() {
  let domain = "crates/actor/domain";
  for (crate_dir, args, expected) in [
    ("./crates/actor/kernel/", &["--lib"][..], &["crates/actor/kernel"][..]),
    ("crates/actor/kernel/fuzz", &[], &["crates/actor/kernel/fuzz"]),
    (domain, &["-p", "fraktor-actor-kernel"], &["crates/actor/kernel"]),
    (domain, &["-pfraktor-actor-kernel@1.0.0"], &["crates/actor/kernel"]),
    (domain, &["--package=fraktor-actor-typed-kernel"], &["crates/actor-typed/kernel"]),
    (domain, &["--manifest-path", "../kernel/Cargo.toml"], &["crates/actor/kernel"]),
    ("", &["--manifest-path=crates/remote/kernel/Cargo.toml"], &["crates/remote/kernel"]),
    (".", &["--manifest-path=/build/crates/remote/kernel/Cargo.toml"], &["crates/remote/kernel"]),
    ("/build/crates/remote/domain", &["--manifest-path=../kernel/Cargo.toml"], &["crates/remote/kernel"]),
    ("crates/stream/kernel", &["--package=fraktor-actor-kernel", "--manifest-path=../../remote/kernel"], &[
      "crates/actor/kernel",
      "crates/remote/kernel",
      "crates/stream/kernel",
    ]),
  ] {
    assert_eq!(crates(crate_dir, args), expected, "{crate_dir} {args:?}");
  }
}

#[test]
fn other_crates_and_arguments_select_no_kernel_crate() {
  for argument in [
    "fraktor-actor-domain",
    "fraktor-actor-kernel-std",
    "fraktor-kernel",
    "fraktor--kernel",
    "fraktor-Actor-kernel",
    "my-fraktor-actor-kernel",
    "--packages=fraktor-actor-kernel",
    "--features=fraktor-actor-kernel",
    "--manifest-path",
    "--manifest-path=",
    "--manifest-path=../domain/Cargo.toml",
    "--manifest-path=crates/actor/kernels/Cargo.toml",
  ] {
    assert_eq!(crates("crates/actor/domain", &[argument]), [""; 0], "{argument}");
  }
}

#[test]
fn an_issue_is_a_number_without_leading_zeros() {
  for text in ["#1", "#3844", "#10"] {
    assert!(is_issue(text), "{text}");
  }
  for text in ["", "#", "3844", "#0", "#03844", "#38a", " #3844", "#3844 ", "##1", "#+1"] {
    assert!(!is_issue(text), "{text}");
  }
}

#[test]
fn an_order_with_an_equal_pair_is_not_distinct() {
  for (items, expected) in
    [(&[][..], true), (&["a"], true), (&["a", "b"], true), (&["b", "a"], false), (&["a", "a"], false)]
  {
    assert_eq!(is_sorted_and_distinct(items), expected, "{items:?}");
  }
}

#[test]
fn a_named_source_and_a_listed_one_need_each_other() {
  let debt = BaselineList::MigrationDebt;
  assert_eq!(source_fault(true, None), Some(SourceFault::Unapproved));
  assert_eq!(source_fault(false, Some(debt)), Some(SourceFault::Stale(debt)));
  assert_eq!(source_fault(true, Some(debt)), None);
  assert_eq!(source_fault(false, None), None);
}

#[test]
fn only_a_rename_brings_a_source_into_the_debt() {
  use AtBase::*;
  use BaselineList::*;
  for (list, at_base, renamed, expected) in [
    (MigrationDebt, Unlisted, false, RowChange::DebtGrowth),
    (MigrationDebt, Unlisted, true, RowChange::Accepted),
    (MigrationDebt, Listed, false, RowChange::Accepted),
    (MigrationDebt, NoBaseline, false, RowChange::Accepted),
    (Exceptions, Unlisted, false, RowChange::NeedsReview),
    (Exceptions, Unlisted, true, RowChange::NeedsReview),
    (Exceptions, Listed, false, RowChange::Accepted),
    (Exceptions, NoBaseline, false, RowChange::Accepted),
  ] {
    assert_eq!(row_change(list, at_base, renamed), expected, "{list:?} {at_base:?} {renamed}");
  }
}

#[test]
fn a_row_names_its_first_fault() {
  let sound = Row {
    exact_keys:       true,
    names_target:     true,
    states_reason:    true,
    names_issue:      true,
    readable_sources: true,
  };
  assert_eq!(row_fault(sound), None);
  let faults = [
    (Row { readable_sources: false, ..sound }, RowFault::Sources),
    (Row { readable_sources: false, names_issue: false, ..sound }, RowFault::Issue),
    (Row { names_issue: false, states_reason: false, ..sound }, RowFault::Reason),
    (Row { states_reason: false, names_target: false, ..sound }, RowFault::Target),
    (Row { names_target: false, exact_keys: false, ..sound }, RowFault::Keys),
  ];
  for (row, fault) in faults {
    assert_eq!(row_fault(row), Some(fault));
  }
}

#[test]
fn a_rename_needs_a_file_that_left_and_one_that_came() {
  let same = Kinship { same_content: true, moved_with_crate: false };
  let with_crate = Kinship { same_content: false, moved_with_crate: true };
  assert!(is_rename(LEFT, CAME, same));
  assert!(is_rename(LEFT, CAME, with_crate));
  assert!(!is_rename(LEFT, CAME, Kinship { same_content: false, moved_with_crate: false }));
  for old in [History { tree: Entry::File, ..LEFT }, History { tree: Entry::Other, ..LEFT }, CAME] {
    assert!(!is_rename(old, CAME, same), "{old:?}");
  }
  for new in [History { base: Entry::File, ..CAME }, History { base: Entry::Other, ..CAME }, LEFT] {
    assert!(!is_rename(LEFT, new, same), "{new:?}");
  }
}

fn listed(path: &str, history: History, content: &str) -> ListedPath {
  ListedPath { path: path.to_owned(), history, content: content.into(), moved_to: None }
}

#[test]
fn a_file_that_left_backs_one_new_path_only() {
  let left = [listed("old", LEFT, "x")];
  let came = [listed("new1", CAME, "x"), listed("new2", CAME, "x")];
  assert_eq!(renames(&left, &came).into_iter().collect::<Vec<_>>(), [("old", "new1")]);
}

#[test]
fn a_new_path_takes_one_old_path_only() {
  let left = [listed("old1", LEFT, "x"), listed("old2", LEFT, "x")];
  let came = [listed("new", CAME, "x")];
  assert_eq!(renames(&left, &came).into_iter().collect::<Vec<_>>(), [("old1", "new")]);
}

#[test]
fn the_move_of_a_crate_goes_before_equal_content() {
  let left = [listed("a/old", LEFT, "x"), ListedPath {
    moved_to: Some("b/new".to_owned()),
    ..listed("b/old", LEFT, "changed since")
  }];
  let came = [listed("b/new", CAME, "x")];
  assert_eq!(renames(&left, &came).into_iter().collect::<Vec<_>>(), [("b/old", "b/new")]);
}

#[test]
fn other_content_is_no_rename() {
  assert!(renames(&[listed("old", LEFT, "x")], &[listed("new", CAME, "y")]).is_empty());
}
