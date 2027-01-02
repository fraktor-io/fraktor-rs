// SPDX-License-Identifier: Apache-2.0
use std::time::Duration;

use retry_backoff_domain::BackoffSchedule;
use workflows_domain::first_party_sync::{classify_branch, BranchFacts, SyncBranch, SOURCES};

use super::{
  branch_facts, keeps_versions, locked_behind, raise_manifest, retry, versions_of, Request, INDEX_LAG, LOCKFILES,
};

const REPOSITORY: &str = "fraktor-io/config-rs";
const ALL: &str = r#"["fraktor-config-domain","fraktor-config-port","fraktor-config-kernel","fraktor-config-adaptor-std","fraktor-config"]"#;

fn request(version: &str, crates: &str) -> Request {
  Request::parse(REPOSITORY, version, crates).unwrap()
}

fn refusal(repository: &str, version: &str, crates: &str) -> String {
  Request::parse(repository, version, crates).map(drop).unwrap_err()
}

#[test]
fn takes_the_payload_of_the_sender() {
  let taken = request("0.5.0", ALL);
  assert_eq!(taken.crates.len(), 5);
  assert_eq!(taken.branch(), "chore/sync-config-rs-0.5.0");
  assert_eq!(taken.title(), "chore(deps): sync fraktor-config crates to 0.5.0");
  let body = taken.body();
  for part in
    [REPOSITORY, "`0.5.0`", "- `fraktor-config`\n", "- `fraktor-config-adaptor-std`\n", "The label `merge-hold`"]
  {
    assert!(body.contains(part), "{part} is not in {body}");
  }
  assert_eq!(request("1.0.0-rc.1", r#"["fraktor-config"]"#).branch(), "chore/sync-config-rs-1.0.0-rc.1");
}

#[test]
fn replaces_only_the_commit_of_the_command() {
  let bot = "github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com>";
  let (reviewer, title) = ("reviewer <reviewer@example.invalid>", "chore(deps): sync fraktor-config crates to 0.5.0");
  let read = |log: &str, preserves| branch_facts(log, &request("0.5.0", ALL), false, preserves);
  let own = format!("{bot}\n{bot}\n{title}\n1a\n\nCargo.lock\nCargo.toml\nfuzz/Cargo.lock\n");
  let facts = BranchFacts {
    carries_request:          false,
    own_author:               true,
    own_committer:            true,
    own_subject:              true,
    parents:                  1,
    only_managed_files:       true,
    preserves_existing_bumps: true,
  };
  assert_eq!(read(&own, true), facts);
  assert_eq!(classify_branch(Some(facts)), SyncBranch::Behind);
  let lost = BranchFacts { preserves_existing_bumps: false, ..facts };
  for (case, log, found) in [
    ("the crate of an earlier event", own, lost),
    ("another author", format!("{reviewer}\n{bot}\n{title}\n1a\n\nCargo.toml\n"), BranchFacts {
      own_author: false,
      ..facts
    }),
    ("amended or rebased", format!("{bot}\n{reviewer}\n{title}\n1a\n\nCargo.toml\n"), BranchFacts {
      own_committer: false,
      ..facts
    }),
    ("another title", format!("{bot}\n{bot}\nfix: call the new name\n1a\n\nCargo.toml\n"), BranchFacts {
      own_subject: false,
      ..facts
    }),
    ("a merge", format!("{bot}\n{bot}\n{title}\n1a 2b\n"), BranchFacts { parents: 2, ..facts }),
    ("the first commit", format!("{bot}\n{bot}\n{title}\n\n\nCargo.toml\n"), BranchFacts { parents: 0, ..facts }),
    ("another file", format!("{bot}\n{bot}\n{title}\n1a\n\nCargo.toml\nsrc/lib.rs\n"), BranchFacts {
      only_managed_files: false,
      ..facts
    }),
    ("nothing", String::new(), BranchFacts {
      own_author: false,
      own_committer: false,
      own_subject: false,
      parents: 0,
      ..facts
    }),
  ] {
    assert_eq!(read(&log, found.preserves_existing_bumps), found, "{case}");
    assert_eq!(classify_branch(Some(found)), SyncBranch::BehindWithWork, "{case}");
  }
}

/// Every file of a tree that has each of the crates at its version.
fn tree(crates: &[(&str, &str)]) -> impl Fn(&str) -> Result<String, String> {
  let manifest = crates.iter().map(|(name, version)| format!("{name} = \"{version}\"\n")).collect::<String>();
  let packages =
    crates.iter().map(|(name, version)| format!("[[package]]\nname = \"{name}\"\nversion = \"{version}\"\n"));
  let (manifest, lockfile) = (format!("[dependencies]\n{manifest}"), packages.collect::<String>());
  move |path| Ok(if path.ends_with(".lock") { lockfile.clone() } else { manifest.clone() })
}

#[test]
fn sees_a_crate_that_a_push_would_lower() {
  let [domain, port, kernel, ..] = SOURCES[0].crates else { panic!("the source has too few crates") };
  let versions = |read: &dyn Fn(&str) -> Result<String, String>| versions_of(SOURCES[0].crates, read).unwrap();
  let branch = tree(&[(domain, "0.4.1"), (port, "0.4.0")]);
  for (case, prepared, keeps) in [
    ("a request for another crate", tree(&[(domain, "0.4.0"), (port, "0.4.1")]), false),
    ("a request for both", tree(&[(domain, "0.4.1"), (port, "0.4.1")]), true),
    ("a newer version on main", tree(&[(domain, "0.5.0"), (port, "0.4.1")]), true),
    ("a pre-release on main", tree(&[(domain, "0.4.1-rc.1"), (port, "0.4.1")]), false),
    ("a crate that main no longer uses", tree(&[(port, "0.4.1"), (kernel, "0.4.1")]), true),
  ] {
    assert_eq!(keeps_versions(&versions(&branch), &versions(&prepared)), keeps, "{case}");
  }
  let (old, new) = (tree(&[(domain, "0.4.0"), (port, "0.4.1")]), tree(&[(domain, "0.4.1"), (port, "0.4.1")]));
  let only_in_one_lockfile = |path: &str| if path == LOCKFILES[2] { branch(path) } else { old(path) };
  assert!(!keeps_versions(&versions(&only_in_one_lockfile), &versions(&old)));
  assert!(keeps_versions(&versions(&only_in_one_lockfile), &versions(&new)));
}

#[test]
fn refuses_every_other_repository() {
  for other in ["", "fraktor-io/config", "other/config-rs", "fraktor-io/config-rs ", "Fraktor-io/config-rs"] {
    assert_eq!(refusal(other, "0.5.0", ALL), format!("{other:?} is no first-party repository"));
  }
}

#[test]
fn refuses_every_version_that_is_not_strict() {
  let others =
    ["", "1", "0.5", "v0.5.0", "0.5.0 ", "0.5.0\n", "00.5.0", "0.5.0+build", "0.5.0-", "0.5.0-a..b", "*", "$(id)"];
  for other in others {
    assert_eq!(refusal(REPOSITORY, other, ALL), format!("{other:?} is no SemVer version without build metadata"));
  }
}

#[test]
fn refuses_crates_that_the_repository_does_not_own() {
  for other in ["fraktor-actor", "fraktor-config-kernel ", "fraktor-config-x", "", "--config"] {
    let crates = format!(r#"["fraktor-config","{other}"]"#);
    let refused = refusal(REPOSITORY, "0.5.0", &crates);
    assert_eq!(refused, format!("{REPOSITORY:?} does not own the crate {other:?}"));
  }
  assert_eq!(refusal(REPOSITORY, "0.5.0", "[]"), "the request names no crate");
  for other in ["", "null", "{}", r#""fraktor-config""#, "[1]", "fraktor-config"] {
    assert!(refusal(REPOSITORY, "0.5.0", other).starts_with("CRATES must be a JSON array"), "{other}");
  }
}

#[test]
fn an_error_has_no_line_break_of_the_request() {
  let hostile = "x\n::add-mask::y";
  let crates = serde_json::to_string(&[hostile]).unwrap();
  for error in [
    refusal(hostile, "0.5.0", ALL),
    refusal(REPOSITORY, hostile, ALL),
    refusal(REPOSITORY, "0.5.0", hostile),
    refusal(REPOSITORY, "0.5.0", &crates),
  ] {
    assert!(!error.contains('\n'), "{error}");
  }
}

const MANIFEST: &str = r#"# A comment.
[workspace.dependencies]
fraktor-actor = { path = "crates/actor" }
fraktor-config = { version = "0.4.0", default-features = false } # kept
fraktor-config-kernel   = '0.4.0'
serde = "0.4.0"

[dev-dependencies]
fraktor-config-port = "0.6.0"
fraktor-config-domain = { workspace = true }
"#;

#[test]
fn raises_only_requested_versions_and_keeps_the_rest_of_the_text() {
  let all = raise_manifest(MANIFEST, &request("0.5.0", ALL)).unwrap();
  let wanted = MANIFEST
    .replace(r#"{ version = "0.4.0""#, r#"{ version = "0.5.0""#)
    .replace("fraktor-config-kernel   = '0.4.0'", r#"fraktor-config-kernel   = "0.5.0""#);
  assert_eq!(all, wanted);
  let one = raise_manifest(MANIFEST, &request("0.5.0", r#"["fraktor-config-kernel"]"#)).unwrap();
  assert_eq!(one, MANIFEST.replace("'0.4.0'", r#""0.5.0""#));
}

#[test]
fn never_lowers_a_version() {
  for version in ["0.4.0", "0.3.9", "0.4.0-rc.1"] {
    assert_eq!(raise_manifest(MANIFEST, &request(version, ALL)).unwrap(), MANIFEST, "{version}");
  }
}

#[test]
fn refuses_a_manifest_that_names_no_full_version() {
  let loose = MANIFEST.replace("'0.4.0'", "\"0.4\"");
  let error = raise_manifest(&loose, &request("0.5.0", ALL)).unwrap_err();
  assert_eq!(error, r#"fraktor-config-kernel: "0.4" is no full version"#);
}

#[test]
fn finds_the_crates_that_a_lockfile_holds_at_an_older_version() {
  let package = |(name, version)| format!("[[package]]\nname = \"{name}\"\nversion = \"{version}\"\n\n");
  let packages = [("fraktor-config-port", "0.5.0"), ("fraktor-config-kernel", "0.4.0"), ("serde", "0.1.0")];
  let lockfile: String = packages.map(package).concat();
  assert_eq!(locked_behind(&lockfile, &request("0.5.0", ALL)).unwrap(), ["fraktor-config-kernel"]);
  assert!(locked_behind(&lockfile, &request("0.4.0", ALL)).unwrap().is_empty());
}

#[test]
fn waits_for_the_index_and_then_gives_up() {
  let mut waits = Vec::new();
  let mut answers = [Err("no such version".to_owned()), Err("no such version".to_owned()), Ok(())].into_iter();
  let schedule = || BackoffSchedule::new(INDEX_LAG);
  let found = retry(schedule(), || answers.next().unwrap(), |wait| waits.push(wait));
  assert_eq!((found, waits.len()), (Ok(()), 2));
  let (mut attempts, mut waits) = (0, Vec::new());
  let refuse = || {
    attempts += 1;
    Err(format!("attempt {attempts}"))
  };
  let missing = retry(schedule(), refuse, |wait| waits.push(wait));
  assert_eq!(missing, Err(format!("attempt {}", waits.len() + 1)));
  assert!(waits.len() >= 3 && waits.iter().sum::<Duration>() < Duration::from_secs(180), "{waits:?}");
}
