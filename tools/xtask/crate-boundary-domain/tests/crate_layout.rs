// SPDX-License-Identifier: Apache-2.0
use crate_boundary_domain::crate_layout::{
  judge_crate, lists, notice_for, ExpectedName, FreezeNotice, LayoutVerdict, PinnedName,
};

fn pinned() -> Vec<PinnedName> {
  vec![PinnedName { path: b"crates/actor-testkit/bundle".to_vec(), name: b"fraktor-testkit".to_vec() }]
}

fn frozen() -> Vec<Vec<u8>> {
  vec![b"crates/cluster/kernel-domain".to_vec()]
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
    ("crates/foo/domain", "fraktor-foo-domain"),
    ("crates/foo/kernel", "fraktor-foo-kernel"),
    ("crates/foo/port", "fraktor-foo-port"),
    ("crates/foo-testkit/bundle", "fraktor-foo-testkit"),
    ("crates/foo-query/bundle", "fraktor-foo-query"),
    ("crates/distributed-data/adaptor-lmdb", "fraktor-distributed-data-adaptor-lmdb"),
    ("crates/actor-testkit/bundle", "fraktor-testkit"),
    ("crates/cluster/kernel-domain", "fraktor-cluster-kernel-domain"),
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
fn refuses_roles_outside_the_list_that_are_not_frozen() {
  for path in [
    "crates/foo/kernel-domain",
    "crates/foo/typed-domain",
    "crates/foo/typed-kernel",
    "crates/foo/typed",
    "crates/foo/query",
    "crates/foo/testkit",
    "crates/foo/subdomain",
    "crates/foo/domains",
    "crates/foo/Domain",
    "crates/foo/-domain",
    "crates/foo/adaptor",
    "crates/foo/adaptor-",
    "crates/foo/adaptors-std",
  ] {
    assert_verdict(path, "fraktor-foo-domain", LayoutVerdict::WrongRole);
  }
}

#[test]
fn refuses_a_group_and_an_adaptor_whose_name_ends_in_a_role() {
  for path in [
    "crates/foo-domain/bundle",
    "crates/foo-kernel/bundle",
    "crates/foo-port/domain",
    "crates/foo-bundle/kernel",
    "crates/foo-adaptor-std/bundle",
    "crates/-domain/bundle",
    "crates/foo/adaptor-domain",
    "crates/foo/adaptor-std-kernel",
  ] {
    assert_verdict(path, "fraktor-foo-domain", LayoutVerdict::WrongRole);
  }
  for (path, name) in [
    ("crates/domain/kernel", "fraktor-domain-kernel"),
    ("crates/subdomain/kernel", "fraktor-subdomain-kernel"),
    ("crates/kernel-tools/domain", "fraktor-kernel-tools-domain"),
    ("crates/foo-adaptor/domain", "fraktor-foo-adaptor-domain"),
  ] {
    assert_verdict(path, name, LayoutVerdict::Accepted);
  }
}

#[test]
fn an_exception_frees_from_one_rule_only() {
  let pinned = LayoutVerdict::WrongName(ExpectedName::Pinned(b"fraktor-testkit"));
  assert_verdict("crates/actor-testkit/bundle", "fraktor-actor-testkit", pinned);
  let frozen = LayoutVerdict::WrongName(ExpectedName::Role { group: b"cluster", role: b"kernel-domain" });
  assert_verdict("crates/cluster/kernel-domain", "fraktor-cluster-domain", frozen);
}

#[test]
fn refuses_a_name_that_is_absent_or_differs_in_one_byte() {
  let expected = LayoutVerdict::WrongName(ExpectedName::Role { group: b"foo", role: b"port" });
  assert_eq!(judge_crate(b"crates/foo/port", None, &pinned(), &frozen()), expected);
  for name in
    ["", "fraktor-", "fraktor-foo", "fraktor-foo-", "fraktor-foo-por", "fraktor-foo-ports", "fraktor_foo-port"]
  {
    assert_verdict("crates/foo/port", name, expected);
  }
  let bundle = LayoutVerdict::WrongName(ExpectedName::Bundle { group: b"foo" });
  assert_verdict("crates/foo/bundle", "fraktor-foo-bundle", bundle);
}

#[test]
fn a_table_lists_whole_paths_and_is_never_silent() {
  assert!(lists(&frozen(), b"crates/cluster/kernel-domain"));
  assert!(!lists(&frozen(), b"crates/cluster"));
  assert!(!lists(&[], b""));
  assert_eq!(notice_for(&frozen()), FreezeNotice::EachCrate);
  assert_eq!(notice_for(&[]), FreezeNotice::EmptyTable);
}
