// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use semver::Version;

use super::{
  entry, escape, nightly, nightly_tag, previous_tag, render, tag_kind, workspace_version,
  TagKind::{Milestone, Nightly},
  BODY_LIMIT, SECTIONS,
};

fn category(message: &str) -> &'static str {
  let entry = entry(&format!("{}\n{message}", "a".repeat(40)));
  SECTIONS.iter().find(|(category, _)| *category == entry.category).unwrap().1
}

/// A history without merges, newest first.
fn line_of_commits(shas: &[&str]) -> BTreeMap<String, Option<usize>> {
  shas.iter().enumerate().map(|(depth, sha)| ((*sha).to_string(), Some(depth))).collect()
}

fn tags(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
  pairs.iter().map(|(name, sha)| ((*name).to_string(), (*sha).to_string())).collect()
}

#[test]
fn every_category_takes_its_conventional_commits() {
  let cases = [
    ("feat!: drop the old API", "Breaking Changes"),
    ("refactor(actor)!: rename a type", "Breaking Changes"),
    ("fix: close the gate\n\nBREAKING CHANGE: the gate is closed", "Breaking Changes"),
    ("docs: note it\n\nBREAKING-CHANGE: it moved", "Breaking Changes"),
    ("rename everything\n\nBREAKING CHANGE: all of it", "Breaking Changes"),
    ("feat(stream): add a stage", "Features"),
    ("Feat: add a stage", "Features"),
    ("perf(actor): skip a lock", "Performance"),
    ("fix(ci): pin the action", "Bug Fixes"),
    ("refactor: move a file", "Refactors"),
    ("docs: feat: is only mentioned", "Other"),
    ("test(actor): cover it", "Other"),
    ("feature: is not a type we know", "Other"),
    ("feat add without a colon", "Other"),
    ("feat(actor: unclosed scope", "Other"),
    ("feat(actor)!:no space", "Other"),
    ("feat!:", "Other"),
    ("!: no type", "Other"),
    ("変更!: no ASCII type", "Other"),
    ("変更\r\n\r\nBREAKING CHANGE: 全部", "Breaking Changes"),
    ("feat(変更)!: scope of another script", "Breaking Changes"),
    ("feat: note it\n\nbreaking change: only upper case counts", "Features"),
    ("fix: quote it\n\nBREAKING CHANGE: is what a footer says.\n\nThe gate stays open.", "Bug Fixes"),
    ("fix: quote it\n\nBREAKING CHANGE: is what a footer says.\n\nRefs: #12", "Bug Fixes"),
    ("fix: quote it\n\nA footer says\nBREAKING CHANGE: something.", "Bug Fixes"),
    ("fix: no blank line\nBREAKING CHANGE: a part of the subject", "Bug Fixes"),
    ("fix: close it\n\nWhy.\n\nRefs #12\nBREAKING CHANGE: it is closed\n  for all\nCloses: 3\n \n", "Breaking Changes"),
    ("feat(actor)!:no space", "Other"),
    ("feat!:", "Other"),
    ("!: no type", "Other"),
    ("変更!: no ASCII type", "Other"),
    ("変更\r\n\r\nBREAKING CHANGE: 全部", "Breaking Changes"),
    ("feat(変更)!: scope of another script", "Breaking Changes"),
    ("feat: note it\n\nbreaking change: only upper case counts", "Features"),
    ("fix: mention it\n\nThis is no BREAKING CHANGE: at the start", "Bug Fixes"),
    ("", "Other"),
  ];
  for (message, expected) in cases {
    assert_eq!(category(message), expected, "{message:?}");
  }
}

#[test]
fn notes_list_the_categories_in_order_and_leave_out_empty_ones() {
  let record = |message: &str| format!("{}\n{message}", "0123456789abcdef".repeat(3));
  let records = [record("chore: tidy"), record("fix(ci): pin it (#12)"), record("feat!: new API")];
  assert_eq!(
    render(&records, Some("v0.1.0")),
    "Commits since `v0.1.0`: 3.\n\n## Breaking Changes\n\n- new API (0123456789)\n\n## Bug Fixes\n\n- **ci:** pin it \
     (#12) (0123456789)\n\n## Other\n\n- chore: tidy (0123456789)\n"
  );
  assert!(render(&records, None).starts_with("Commits up to this release: 3.\n"));
}

#[test]
fn subjects_neither_mention_users_nor_open_html_tags() {
  let entry = entry("abc\nfix: keep `Arc<T> @x` but not Box<T> from @octocat");
  assert_eq!(entry.text, "- keep `Arc<\u{200b}T> @\u{200b}x` but not Box<\u{200b}T> from @\u{200b}octocat (abc)\n");
  // Backtick runs of different lengths: `@user` stands outside the code span here.
  assert_eq!(escape("``a`b`` @user `"), "``a`b`` @\u{200b}user `");
}

#[test]
fn a_revision_never_reaches_git_as_an_option() {
  for rev in ["-", "--all", "--output=/tmp/notes"] {
    assert_eq!(
      nightly(rev, "2026122700", false, "unused"),
      Err(format!("release-notes: {rev} is an option, not a revision"))
    );
  }
}

#[test]
fn notes_stay_within_the_limit_and_count_what_they_leave_out() {
  let records: Vec<_> = (0..4000).map(|n| format!("{n:040}\nchore: {}", "x".repeat(60))).collect();
  let mut records = records;
  records.push(format!("{}\nfix: the oldest commit", "f".repeat(40)));
  let notes = render(&records, None);
  assert!(notes.len() < BODY_LIMIT + 100, "{}", notes.len());
  assert!(notes.contains("- the oldest commit (ffffffffff)\n"));
  let listed = notes.matches("- chore: ").count();
  assert!(notes.ends_with(&format!("- {} more commits are not listed.\n", 4000 - listed)));
}

#[test]
fn tag_kinds() {
  for (tag, kind) in [
    ("v0.1.0", Some(Milestone)),
    ("v1.20.3", Some(Milestone)),
    ("v0.1.0-nightly.20261227-12", Some(Nightly)),
    ("v0.1.0-nightly.20261227", None),
    ("v0.1.0-nightly.2026122-12", None),
    ("v0.1.0-nightly.20261227-1", None),
    ("v0.1.0-rc.1", None),
    ("v0.1.0+build", None),
    ("0.1.0", None),
    ("v0.1", None),
    ("aeneas-mirror-nightly-2026.12.04-bdd300b", None),
  ] {
    assert_eq!(tag_kind(tag), kind, "{tag}");
  }
}

#[test]
fn a_milestone_ignores_nightly_tags_and_a_nightly_accepts_both() {
  let commits = line_of_commits(&["d", "c", "b", "a"]);
  let tags = tags(&[
    ("v0.1.0", "a"),
    ("v0.1.0-nightly.20261227-00", "b"),
    ("v0.1.0-nightly.20261227-12", "c"),
    ("v9.0.0", "elsewhere"),
    ("other", "d"),
  ]);
  assert_eq!(previous_tag(&commits, &tags, Milestone), Some("v0.1.0"));
  assert_eq!(previous_tag(&commits, &tags, Nightly), Some("v0.1.0-nightly.20261227-12"));
  assert_eq!(previous_tag(&line_of_commits(&["a"]), &tags, Nightly), Some("v0.1.0"));
  assert_eq!(previous_tag(&line_of_commits(&["d"]), &tags, Nightly), None);
}

#[test]
fn a_scheduled_nightly_takes_the_hour_of_its_slot() {
  let version = Version::new(0, 1, 0);
  for (at, scheduled, tag) in [
    ("2026122700", true, "v0.1.0-nightly.20261227-00"),
    ("2026122711", true, "v0.1.0-nightly.20261227-00"),
    ("2026122713", true, "v0.1.0-nightly.20261227-12"),
    ("2026122723", true, "v0.1.0-nightly.20261227-12"),
    ("2026122709", false, "v0.1.0-nightly.20261227-09"),
  ] {
    let made = nightly_tag(&version, at, scheduled).unwrap();
    assert_eq!(made, tag);
    assert_eq!(tag_kind(&made), Some(Nightly));
  }
  for at in ["", "20261227", "2026122724", "202612271", "2026-12-27", "20261227123", "２０２６"] {
    assert!(nightly_tag(&version, at, true).unwrap_err().contains("YYYYMMDDHH"), "{at}");
  }
}

#[test]
fn the_workspace_version_is_absent_valid_or_refused() {
  let read = |line: &str| workspace_version(&format!("[workspace.package]\nedition = \"2021\"\n{line}\n"));
  assert_eq!(read(""), Ok(None));
  assert_eq!(read("version = \"0.1.0\""), Ok(Some(Version::new(0, 1, 0))));
  for line in ["version = \"0.1.0-rc.1\"", "version = \"0.1\"", "version = 1"] {
    assert!(read(line).unwrap_err().contains("not a release version"), "{line}");
  }
}
