// SPDX-License-Identifier: Apache-2.0
use super::{
  super::sources::{Crate, Sources, Status, Suite},
  *,
};

fn matrix() -> Matrix {
  let found = |group: &str, role: &str| Crate {
    group: group.to_owned(),
    role: role.to_owned(),
    package: format!("fraktor-{group}-{role}"),
  };
  let suite =
    |module: &str, status, passing_cases| Suite { module: module.to_owned(), status, passing_cases, package: None };
  Matrix::new(Sources {
    crates: vec![found("actor", "kernel"), found("actor", "bundle"), found("cluster", "domain")],
    suites: vec![suite("actor", Status::Green, 7), suite("actor", Status::Red, 2), suite("docs", Status::DoNotPort, 0)],
    examples: vec!["actor/classic".to_owned()],
    ..Sources::default()
  })
}

/// The cells of every table row, in the order of the page.
fn rows(page: &str) -> Vec<Vec<&str>> {
  page.lines().filter(|line| line.starts_with("| ")).map(|line| line.trim_matches('|').split('|').collect()).collect()
}

#[test]
fn the_overview_shows_the_evidence_of_each_group() {
  let page = render(&matrix(), Language::English);
  for row in [
    "| [actor](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor) | L2 Beta | 50% (1 / 2) | 9 | 0 / 0 | 0 | 1 |",
    "| [cluster](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster) | L1 Domain-only | n/a (0 / 0) | 0 | 0 / 0 | 0 | 0 |",
    "| Other | - | n/a (0 / 0) | 0 | 0 / 0 | 0 | 0 |",
    "| **Total** | - | 50% (1 / 2) | 9 | 0 / 0 | 0 | 1 |",
    "| [actor](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor) | `bundle`, `kernel` |",
    "| Other | 0 | 0 | 0 | n/a | 0 | 1 | 0 |",
    "| [`actor/classic`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/actor/classic) | 1 |",
  ] {
    assert!(page.lines().any(|line| line == row), "no row {row} in\n{page}");
  }
}

#[test]
fn both_languages_print_the_thresholds_that_decide_the_level() {
  for language in [Language::English, Language::Japanese] {
    let page = render(&matrix(), language);
    let rule = |code: &str| page.lines().find(|line| line.starts_with(&format!("| {code} "))).unwrap().to_owned();
    assert!(rule("L3").contains(&format!("{USABLE_COVERAGE_PERCENT}%")), "{page}");
    assert!(rule("L3").contains(&USABLE_EXAMPLES.to_string()), "{page}");
    assert!(rule("L2").contains(&BETA_EXAMPLES.to_string()), "{page}");
    assert!(!page.contains("{coverage}") && !page.contains("{examples}"), "{page}");
  }
}

#[test]
fn both_languages_have_the_same_tables() {
  let (english, japanese) = (render(&matrix(), Language::English), render(&matrix(), Language::Japanese));
  let shape = |page: &str| rows(page).iter().map(Vec::len).collect::<Vec<_>>();
  assert_eq!(shape(&english), shape(&japanese));
  assert!(!shape(&english).is_empty());
}

#[test]
fn each_language_links_only_its_own_pages() {
  let (english, japanese) = (render(&matrix(), Language::English), render(&matrix(), Language::Japanese));
  assert_eq!(english.matches(".ja.md").count(), 1, "the language switcher only");
  assert_eq!(japanese.matches(".md)").count() - japanese.matches(".ja.md)").count(), 1, "the language switcher only");
}

#[test]
fn a_percentage_is_rounded_down_and_absent_without_suites() {
  let show = |green, counted| percent(Coverage { green, counted });
  assert_eq!(show(0, 0), "n/a");
  assert_eq!(show(0, 3), "0%");
  assert_eq!(show(2, 3), "66%");
  assert_eq!(show(999, 1000), "99%");
  assert_eq!(show(3, 3), "100%");
  assert_eq!(show(u32::MAX, u32::MAX), "100%");
}
