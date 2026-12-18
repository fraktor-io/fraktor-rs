// SPDX-License-Identifier: Apache-2.0
use loc_badges_domain::{abbreviate, category, step, Category, Rounded, Scale, Scope, Segment};

fn classify(path: &[Segment]) -> Category {
  category(path.iter().fold(Scope::Root, |scope, segment| step(scope, *segment)))
}

#[test]
fn only_library_sources_outside_tests_are_product() {
  use Segment::*;
  let cases = [
    (vec![Crates, Other, Src, Other], Category::Product),
    (vec![Crates, Other, Src, Other, Other, Other], Category::Product),
    (vec![Crates, Testkit, Src, Other], Category::Testkit),
    (vec![Crates, Other, Tests, Other], Category::Test),
    (vec![Crates, Other, Src, TestModule], Category::Test),
    (vec![Crates, Other, Src, Other, Tests, Other], Category::Test),
    (vec![Crates, Other, Src, Other, TestModule, Other], Category::Test),
    (vec![Crates, Other, Examples, Other], Category::Example),
    (vec![Crates, Other, Benches, Other], Category::Bench),
    (vec![Crates, Other, Other], Category::Other),
    (vec![Examples, Src, Other], Category::Example),
    (vec![Benches, Other], Category::Bench),
    (vec![Tools, Crates, Other, Src, Other], Category::Tooling),
    (vec![Other, Src, Other], Category::Other),
  ];
  for (path, expected) in cases {
    assert_eq!(classify(&path), expected, "{path:?}");
  }
}

#[test]
fn an_excluded_scope_absorbs_every_later_segment() {
  use Segment::*;
  let segments = [Crates, Src, Tests, Examples, Benches, Tools, Testkit, TestModule, Other];
  for scope in [Scope::Testkit, Scope::Test, Scope::Example, Scope::Bench, Scope::Tooling, Scope::Other] {
    for segment in segments {
      assert_eq!(step(scope, segment), scope);
    }
  }
}

#[test]
fn counts_round_down_and_never_overstate() {
  let cases = [
    (0, 0, 0, Scale::One),
    (999, 999, 0, Scale::One),
    (1_000, 1, 0, Scale::Thousand),
    (1_999, 1, 0, Scale::Thousand),
    (999_999, 999, 0, Scale::Thousand),
    (1_000_000, 1, 0, Scale::Million),
    (1_099_999, 1, 0, Scale::Million),
    (1_100_000, 1, 1, Scale::Million),
    (1_999_999, 1, 9, Scale::Million),
    (12_345_678, 12, 3, Scale::Million),
    (1_000_000_000, 1_000, 0, Scale::Million),
    (u64::MAX, u64::MAX / 1_000_000, (u64::MAX / 100_000) % 10, Scale::Million),
  ];
  for (count, whole, tenth, scale) in cases {
    assert_eq!(abbreviate(count), Rounded { whole, tenth, scale }, "{count}");
  }
}
