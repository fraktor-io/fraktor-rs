// SPDX-License-Identifier: Apache-2.0
//! `xtask release-notes`: the Markdown notes of a GitHub Release, by Conventional Commits type.
//!
//! `milestone <vX.Y.Z>` covers the commits since the previous milestone tag. `nightly <rev>` covers
//! the commits since the newest milestone or nightly tag and prints the tag to create, or nothing
//! when `rev` has no commit to release or when the workspace has no version yet (none, or `0.0.0`).
use std::{collections::BTreeMap, fs, process::Command};

use semver::Version;
use workflows_domain::release_tags::{
  body_line, classify_commit, is_uninitialized_version, kind_of_tag, measure_depths, nightly_prerelease,
  previous_tag_index, ParentLink, ReleaseCategory, TagKind, TagSite,
};

const USAGE: &str = "usage: xtask release-notes milestone <vX.Y.Z> --notes-file <file>\n       \
                     xtask release-notes nightly <rev> --at <YYYYMMDDHH> [--scheduled] --notes-file <file>";
/// GitHub refuses a release body of more than 125,000 characters.
const BODY_LIMIT: usize = 120_000;
const SECTIONS: [(ReleaseCategory, &str); 6] = [
  (ReleaseCategory::Breaking, "Breaking Changes"),
  (ReleaseCategory::Features, "Features"),
  (ReleaseCategory::Performance, "Performance"),
  (ReleaseCategory::BugFixes, "Bug Fixes"),
  (ReleaseCategory::Refactors, "Refactors"),
  (ReleaseCategory::Other, "Other"),
];

#[derive(Debug, PartialEq, Eq)]
struct Entry {
  category: ReleaseCategory,
  text:     String,
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let args: Vec<_> = args.iter().map(String::as_str).collect();
  match args.as_slice() {
    | ["milestone", tag, "--notes-file", file] => milestone(tag, file),
    | ["nightly", rev, "--at", at, "--notes-file", file] => nightly(rev, at, false, file),
    | ["nightly", rev, "--at", at, "--scheduled", "--notes-file", file] => nightly(rev, at, true, file),
    | _ => Err(USAGE.to_string()),
  }
}

fn milestone(tag: &str, file: &str) -> Result<(), String> {
  if tag_kind(tag) != Some(TagKind::Milestone) {
    return Err(format!("release-notes: {tag} is not a milestone tag (vX.Y.Z)"));
  }
  let tags = tags()?;
  let earlier: Vec<_> = tags.iter().filter(|(name, _)| name != tag).cloned().collect();
  let rev = format!("refs/tags/{tag}");
  let previous = previous_tag(&ancestry(&rev)?, &earlier, TagKind::Milestone);
  write(file, &render(&messages(previous, &rev)?, previous))
}

fn nightly(rev: &str, at: &str, scheduled: bool, file: &str) -> Result<(), String> {
  if rev.starts_with('-') {
    return Err(format!("release-notes: {rev} is an option, not a revision"));
  }
  let tags = tags()?;
  let previous = previous_tag(&ancestry(rev)?, &tags, TagKind::Nightly);
  let commits = messages(previous, rev)?;
  if commits.is_empty() {
    eprintln!("release-notes: no commit since {}", previous.unwrap_or("the first commit"));
    return Ok(());
  }
  let Some(version) = workspace_version(&git(&["show", &format!("{rev}:Cargo.toml")])?)? else {
    eprintln!("::warning::No nightly release: Cargo.toml has no version in [workspace.package]");
    return Ok(());
  };
  if is_uninitialized_version(version.major, version.minor, version.patch) {
    eprintln!("::warning::No nightly release: Cargo.toml [workspace.package] version is uninitialized ({version})");
    return Ok(());
  }
  let tag = nightly_tag(&version, at, scheduled)?;
  if tags.iter().any(|(name, _)| *name == tag) {
    return Err(format!("release-notes: {tag} already exists on an earlier commit"));
  }
  write(file, &render(&commits, previous))?;
  println!("{tag}");
  Ok(())
}

fn write(file: &str, notes: &str) -> Result<(), String> {
  fs::write(file, notes).map_err(|e| format!("release-notes: {file}: {e}"))
}

fn git(args: &[&str]) -> Result<String, String> {
  let out = Command::new("git").args(args).output().map_err(|e| format!("release-notes: git: {e}"))?;
  if !out.status.success() {
    return Err(format!("release-notes: git {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim()));
  }
  Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Every tag with the commit it points at, through an annotated tag too.
fn tags() -> Result<Vec<(String, String)>, String> {
  let format = "--format=%(refname:strip=2) %(objectname) %(*objectname)";
  let mut found = Vec::new();
  for line in git(&["for-each-ref", format, "refs/tags"])?.lines() {
    let mut fields = line.split_whitespace();
    if let (Some(name), Some(object)) = (fields.next(), fields.next()) {
      found.push((name.to_string(), fields.next().unwrap_or(object).to_string()));
    }
  }
  Ok(found)
}

/// Every commit of the history of `rev` with its distance from `rev` in parent links.
fn ancestry(rev: &str) -> Result<BTreeMap<String, Option<usize>>, String> {
  let listed = git(&["rev-list", "--topo-order", "--parents", &format!("{rev}^{{commit}}"), "--"])?;
  let commits: Vec<Vec<_>> = listed.lines().map(|line| line.split(' ').collect()).collect();
  let places: BTreeMap<_, _> = commits.iter().enumerate().map(|(place, shas)| (shas[0], place)).collect();
  let mut links = Vec::new();
  for (child, shas) in commits.iter().enumerate() {
    links.extend(shas[1..].iter().filter_map(|sha| places.get(sha)).map(|&parent| ParentLink { child, parent }));
  }
  let mut depths = vec![None; commits.len()];
  measure_depths(&mut depths, &links);
  Ok(commits.iter().map(|shas| shas[0].to_string()).zip(depths).collect())
}

/// The commits of `previous..rev`, or all of `rev`, newest first, as `<sha>\n<message>`.
fn messages(previous: Option<&str>, rev: &str) -> Result<Vec<String>, String> {
  let range = previous.map_or_else(|| rev.to_string(), |tag| format!("refs/tags/{tag}..{rev}"));
  let log = git(&["log", "-z", "--no-merges", "--topo-order", "--format=%H%n%B", &range, "--"])?;
  Ok(log.split('\0').filter(|record| !record.is_empty()).map(str::to_string).collect())
}

fn tag_kind(tag: &str) -> Option<TagKind> {
  let version = Version::parse(tag.strip_prefix('v')?).ok()?;
  kind_of_tag(version.pre.as_bytes(), !version.build.is_empty())
}

/// The tag that the notes of a release of the given kind start from. `history` has the distance of
/// each commit.
fn previous_tag<'a>(
  history: &BTreeMap<String, Option<usize>>,
  tags: &'a [(String, String)],
  release: TagKind,
) -> Option<&'a str> {
  let sites: Vec<_> = tags
    .iter()
    .map(|(name, sha)| TagSite { kind: tag_kind(name), depth: history.get(sha).copied().flatten() })
    .collect();
  previous_tag_index(&sites, release).map(|index| tags[index].0.as_str())
}

fn workspace_version(manifest: &str) -> Result<Option<Version>, String> {
  let manifest: toml::Table = manifest.parse().map_err(|e| format!("release-notes: Cargo.toml: {e}"))?;
  let version = manifest.get("workspace").and_then(|w| w.get("package")).and_then(|p| p.get("version"));
  let Some(version) = version else {
    return Ok(None);
  };
  let parsed = version.as_str().and_then(|text| Version::parse(text).ok());
  parsed
    .filter(|v| v.pre.is_empty() && v.build.is_empty())
    .map(Some)
    .ok_or_else(|| format!("release-notes: Cargo.toml: {version} is not a release version (X.Y.Z)"))
}

fn nightly_tag(version: &Version, at: &str, scheduled: bool) -> Result<String, String> {
  let prerelease = nightly_prerelease(at.as_bytes(), scheduled)
    .ok_or_else(|| format!("release-notes: {at} is not a UTC time of the form YYYYMMDDHH"))?;
  Ok(format!("v{version}-{}", prerelease.map(char::from).iter().collect::<String>()))
}

fn entry(record: &str) -> Entry {
  let (sha, message) = record.split_once('\n').unwrap_or((record, ""));
  let (subject, body) = message.split_once('\n').unwrap_or((message, ""));
  let body: Vec<_> = body.lines().map(|line| body_line(line.as_bytes())).collect();
  let subject = subject.trim();
  let short = sha.get(..10).unwrap_or(sha);
  let commit = classify_commit(subject.as_bytes(), &body);
  let text = match commit.header {
    | Some(header) if commit.category != ReleaseCategory::Other => {
      let description = escape(subject[header.description..].trim_start());
      match header.scope_end {
        | Some(end) => format!("**{}:** {description}", escape(&subject[header.type_end + 1..end])),
        | None => description,
      }
    },
    | _ => escape(subject),
  };
  Entry { category: commit.category, text: format!("- {text} ({short})\n") }
}

/// Keep a subject from notifying a user (`@name`) or from opening an HTML tag. A zero-width space
/// does both and shows as written inside a code span too, so no span has to be recognized.
fn escape(text: &str) -> String {
  text.replace('<', "<\u{200b}").replace('@', "@\u{200b}")
}

fn render(records: &[String], previous: Option<&str>) -> String {
  let entries: Vec<_> = records.iter().map(|record| entry(record)).collect();
  let mut notes = previous.map_or_else(
    || format!("Commits up to this release: {}.\n", records.len()),
    |tag| format!("Commits since `{tag}`: {}.\n", records.len()),
  );
  for (category, title) in SECTIONS {
    let group: Vec<_> = entries.iter().filter(|entry| entry.category == category).collect();
    if group.is_empty() {
      continue;
    }
    notes.push_str(&format!("\n## {title}\n\n"));
    let mut listed = 0;
    for entry in &group {
      if notes.len() + entry.text.len() > BODY_LIMIT {
        break;
      }
      notes.push_str(&entry.text);
      listed += 1;
    }
    if listed < group.len() {
      notes.push_str(&format!("- {} more commits are not listed.\n", group.len() - listed));
    }
  }
  notes
}

#[cfg(test)]
#[path = "release_notes_test.rs"]
mod tests;
