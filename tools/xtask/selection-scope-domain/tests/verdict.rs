// SPDX-License-Identifier: Apache-2.0
use selection_scope_domain::{verdict, Change, Verdict};

fn decide(changed: bool, docs: bool) -> Verdict {
  verdict(Change { changed, docs })
}

#[test]
fn an_empty_change_is_regular() {
  assert_eq!(decide(false, true), Verdict { docs_only: false });
  assert_eq!(decide(false, false), Verdict { docs_only: false });
}

#[test]
fn every_change_being_documentation_is_docs_only() {
  assert_eq!(decide(true, true), Verdict { docs_only: true });
}

#[test]
fn any_other_path_keeps_the_regular_selection() {
  assert_eq!(decide(true, false), Verdict { docs_only: false });
}

#[test]
fn codes_are_stable_and_distinct() {
  assert_eq!(verdict(Change { changed: true, docs: true }).code(), "docs-only");
  assert_eq!(verdict(Change { changed: true, docs: false }).code(), "regular");
  assert_eq!(verdict(Change { changed: false, docs: true }).code(), "regular");
}
