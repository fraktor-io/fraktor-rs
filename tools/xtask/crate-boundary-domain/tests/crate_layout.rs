// SPDX-License-Identifier: Apache-2.0
use crate_boundary_domain::crate_layout::{
  judge_crate, lists, notice_for, ExpectedName, FreezeNotice, LayoutVerdict, PinnedName,
};

fn pinned() -> Vec<PinnedName> {
  vec![PinnedName { path: b"crates/actor/testkit".to_vec(), name: b"fraktor-testkit".to_vec() }]
}

fn frozen() -> Vec<Vec<u8>> {
  vec![b"crates/cluster/domain".to_vec()]
}

fn assert_verdict(path: &str, name: &str, expected: LayoutVerdict<'_>) {
  let (pinned, frozen) = (pinned(), frozen());
  let verdict = judge_crate(path.as_bytes(), Some(name.as_bytes()), &pinned, &frozen);
  assert_eq!(verdict, expected, "{path} {name}");
}

#[test]
fn accepts_the_name_that_the_path_asks_for() {
  for (path, name) in [
    ("crates/foo/bundle", "fraktor-foo"),
    ("crates/foo/kernel-domain", "fraktor-foo-kernel-domain"),
    ("crates/foo/typed-domain", "fraktor-foo-typed-domain"),
    ("crates/distributed-data/adaptor-lmdb", "fraktor-distributed-data-adaptor-lmdb"),
    ("crates/actor/testkit", "fraktor-testkit"),
    ("crates/cluster/domain", "fraktor-cluster-domain"),
  ] {
    assert_verdict(path, name, LayoutVerdict::Accepted);
  }
}

#[test]
fn refuses_every_other_depth() {
  for path in [
    "",
    "crates",
    "crates/",
    "crates/foo",
    "crates/foo-domain",
    "crates/foo/",
    "crates//foo",
    "crates/foo/bar/baz",
    "crates/foo/bar/",
    "/crates/foo/bar",
    "tools/foo/bar",
    "cratesx/foo/bar",
  ] {
    assert_verdict(path, "fraktor-foo-bar", LayoutVerdict::WrongDepth);
  }
}

#[test]
fn refuses_domain_roles_that_are_not_frozen() {
  for path in [
    "crates/foo/domain",
    "crates/foo/other-domain",
    "crates/foo/-domain",
    "crates/foo/xkernel-domain",
    "crates/foo/kernel-domain-domain",
    "crates/foo-domain/bundle",
    "crates/foo-domain/kernel-domain",
  ] {
    assert_verdict(path, "fraktor-foo-domain", LayoutVerdict::WrongDomainRole);
  }
  let near = LayoutVerdict::WrongName(ExpectedName::Role { group: b"foo", role: b"subdomain" });
  assert_verdict("crates/foo/subdomain", "", near);
}

#[test]
fn an_exception_frees_from_one_rule_only() {
  let pinned = LayoutVerdict::WrongName(ExpectedName::Pinned(b"fraktor-testkit"));
  assert_verdict("crates/actor/testkit", "fraktor-actor-testkit", pinned);
  let frozen = LayoutVerdict::WrongName(ExpectedName::Role { group: b"cluster", role: b"domain" });
  assert_verdict("crates/cluster/domain", "fraktor-cluster-kernel-domain", frozen);
}

#[test]
fn refuses_a_name_that_is_absent_or_differs_in_one_byte() {
  let expected = LayoutVerdict::WrongName(ExpectedName::Role { group: b"foo", role: b"bar" });
  assert_eq!(judge_crate(b"crates/foo/bar", None, &pinned(), &frozen()), expected);
  for name in ["", "fraktor-", "fraktor-foo", "fraktor-foo-", "fraktor-foo-ba", "fraktor-foo-barn", "fraktor_foo-bar"] {
    assert_verdict("crates/foo/bar", name, expected);
  }
  let bundle = LayoutVerdict::WrongName(ExpectedName::Bundle { group: b"foo" });
  assert_verdict("crates/foo/bundle", "fraktor-foo-bundle", bundle);
}

#[test]
fn a_table_lists_whole_paths_and_is_never_silent() {
  assert!(lists(&frozen(), b"crates/cluster/domain"));
  assert!(!lists(&frozen(), b"crates/cluster"));
  assert!(!lists(&[], b""));
  assert_eq!(notice_for(&frozen()), FreezeNotice::EachCrate);
  assert_eq!(notice_for(&[]), FreezeNotice::EmptyTable);
}
