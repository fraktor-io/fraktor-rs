// SPDX-License-Identifier: Apache-2.0
//! `xtask sync-first-party-crates`: updates this workspace to a release of a first-party crate.
//!
//! `prepare` checks the request and raises the versions in the checkout. `propose` pushes them to
//! the branch of the release and opens a Draft pull request. Both read the request from the
//! environment, where `sync-first-party-crates.yml` puts the values that somebody else chose, and
//! check it again. `workflows_domain::first_party_sync` decides which request is taken and what is
//! left to do.

use std::{
  collections::BTreeSet,
  env,
  fs::{self, OpenOptions},
  io::Write,
  ops::Range,
  path::Path,
  process::{Command, Output},
  thread,
  time::Duration,
};

use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use semver::Version;
use serde_json::Value;
use tempfile::TempPath;
use toml_edit::{Document, Item};
use workflows_domain::first_party_sync::{
  classify_branch, next_step, request_fault, BranchFacts, NextStep, RequestFacts, RequestFault, Source, SOURCES,
};

#[cfg(test)]
#[path = "first_party_sync_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask sync-first-party-crates prepare|propose (reads SOURCE_REPO, VERSION, CRATES)";
/// The manifests that name a version of a first-party crate.
const MANIFESTS: [&str; 2] = ["Cargo.toml", "benchmarks/codspeed/Cargo.toml"];
/// The lockfiles that hold one. Jobs of CI build each of them with `--locked`.
const LOCKFILES: [&str; 3] = ["Cargo.lock", "benchmarks/codspeed/Cargo.lock", "fuzz/Cargo.lock"];
const DEPENDENCIES: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];
/// The index of crates.io can lag a few seconds behind an upload.
const INDEX_LAG: BackoffPolicy = BackoffPolicy::new(5_000, 40_000, 2, 5, None);
/// Keeps a Draft away from `draft-ready`. CI of a Ready pull request runs the build scripts of the
/// new crates on our own runners, so somebody has to look at the release first.
const HOLD: &str = "merge-hold";
/// The author and committer of the commit that `propose` makes.
const AUTHOR: &str = "github-actions[bot]";
const EMAIL: &str = "41898282+github-actions[bot]@users.noreply.github.com";
/// Answers Git with the token in the environment, so that it is in no argument and in no URL.
#[cfg(unix)]
const ASKPASS: &str = "#!/bin/sh
case \"$1\" in
  Username*) printf '%s\\n' x-access-token ;;
  *) printf '%s\\n' \"$GH_TOKEN\" ;;
esac
";

struct Request {
  source:  &'static Source,
  version: Version,
  crates:  Vec<&'static str>,
}

impl Request {
  fn from_env() -> Result<Self, String> {
    let read = |name: &str| env::var(name).map_err(|err| format!("{name}: {err}"));
    Self::parse(&read("SOURCE_REPO")?, &read("VERSION")?, &read("CRATES")?)
  }

  /// `crates` is a JSON array of names. An error quotes the values, so a line break in one cannot
  /// start a workflow command in the log.
  fn parse(repository: &str, version: &str, crates: &str) -> Result<Self, String> {
    let names: Vec<String> = serde_json::from_str(crates)
      .map_err(|_| format!("CRATES must be a JSON array of crate names, not {crates:?}"))?;
    let source = SOURCES.iter().find(|source| source.repository == repository);
    let parsed = Version::parse(version).ok().filter(|version| version.build.is_empty());
    let owned = source.map_or(&[][..], |source| source.crates);
    let foreign = names.iter().map(String::as_str).find(|name| !owned.contains(name));
    let fault = request_fault(RequestFacts {
      known_source:    source.is_some(),
      valid_version:   parsed.is_some(),
      names_a_crate:   !names.is_empty(),
      names_a_foreign: foreign.is_some(),
    });
    match (fault, source, parsed) {
      | (None, Some(source), Some(version)) => {
        let crates = source.crates.iter().copied().filter(|name| names.iter().any(|other| other == name)).collect();
        Ok(Self { source, version, crates })
      },
      | (Some(RequestFault::Version), ..) => Err(format!("{version:?} is no SemVer version without build metadata")),
      | (Some(RequestFault::NoCrate), ..) => Err("the request names no crate".into()),
      | (Some(RequestFault::ForeignCrate), ..) => {
        Err(format!("{repository:?} does not own the crate {:?}", foreign.unwrap_or_default()))
      },
      | _ => Err(format!("{repository:?} is no first-party repository")),
    }
  }

  /// One branch for each source and version, so that a repeated event finds the first one.
  fn branch(&self) -> String {
    let name = self.source.repository.rsplit('/').next().unwrap_or_default();
    format!("chore/sync-{name}-{}", self.version)
  }

  fn title(&self) -> String {
    format!("chore(deps): sync {} crates to {}", self.source.family, self.version)
  }

  fn body(&self) -> String {
    let Self { source, version, crates } = self;
    let list: String = crates.iter().map(|name| format!("- `{name}`\n")).collect();
    let repository = source.repository;
    format!(
      "## Why\n\n`{repository}` released version `{version}` on crates.io, and this workspace uses an older one.\n\n## \
       What changed\n\nThe manifests and the lockfiles take version `{version}` of these crates, where they use \
       them:\n\n{list}\n## Review\n\nThe label `{HOLD}` holds this Draft until somebody has looked at the release. \
       Without it the automation can mark the pull request as ready, and CI then runs the build scripts of the new \
       crates. Remove the label after the review.\n\n\
       `sync-first-party-crates.yml` opened this pull request and changed only versions. An incompatible release can \
       need changes in code: push them to this branch. A later release event never overwrites them.\n\n\
       Release: https://github.com/{repository}/releases/tag/v{version}\n"
    )
  }
}

/// A crate and a version that a file has for it.
type Held = (&'static str, Version);

fn string_at(item: &Item) -> Option<(&str, Range<usize>)> {
  let named = if item.is_str() { item } else { item.get("version")? };
  Some((named.as_str()?, named.span()?))
}

/// The versions that `manifest` names for `crates`, each with its place in the text.
fn manifest_versions(manifest: &str, crates: &[&'static str]) -> Result<Vec<(Held, Range<usize>)>, String> {
  let doc = Document::parse(manifest).map_err(|err| err.to_string())?;
  let shared = doc.get("workspace").and_then(|workspace| workspace.get("dependencies"));
  let tables = DEPENDENCIES.iter().filter_map(|table| doc.get(table)).chain(shared);
  let mut versions = Vec::new();
  for (table, name) in tables.flat_map(|table| crates.iter().map(move |name| (table, *name))) {
    let Some((text, span)) = table.get(name).and_then(string_at) else { continue };
    let version = Version::parse(text).map_err(|_| format!("{name}: {text:?} is no full version"))?;
    versions.push(((name, version), span));
  }
  Ok(versions)
}

/// `manifest` with every requested crate at the requested version or a newer one. The rest of the
/// text stays as it is.
fn raise_manifest(manifest: &str, request: &Request) -> Result<String, String> {
  let mut old = manifest_versions(manifest, &request.crates)?;
  old.retain(|((_, version), _)| *version < request.version);
  old.sort_unstable_by_key(|(_, span)| span.start);
  let mut raised = manifest.to_owned();
  for (_, span) in old.into_iter().rev() {
    raised.replace_range(span, &format!("\"{}\"", request.version));
  }
  Ok(raised)
}

/// The versions at which `lockfile` holds `crates`.
fn locked_versions(lockfile: &str, crates: &[&'static str]) -> Result<Vec<Held>, String> {
  let doc = Document::parse(lockfile).map_err(|err| err.to_string())?;
  let packages = doc.get("package").and_then(Item::as_array_of_tables).ok_or("the lockfile has no package")?;
  let mut versions = Vec::new();
  for package in packages {
    let text = |key: &str| package.get(key).and_then(Item::as_str).ok_or_else(|| format!("a package has no {key}"));
    let held = text("name")?;
    let Some(name) = crates.iter().find(|name| **name == held) else { continue };
    versions.push((*name, Version::parse(text("version")?).map_err(|err| format!("{name}: {err}"))?));
  }
  Ok(versions)
}

/// The requested crates that `lockfile` holds at an older version.
fn locked_behind(lockfile: &str, request: &Request) -> Result<Vec<&'static str>, String> {
  let mut versions = locked_versions(lockfile, &request.crates)?;
  versions.retain(|(_, version)| *version < request.version);
  Ok(versions.into_iter().map(|(name, _)| name).collect::<BTreeSet<_>>().into_iter().collect())
}

/// The versions that each file has for `crates`. `read` gives the text of a file.
fn versions_of(
  crates: &[&'static str],
  read: impl Fn(&str) -> Result<String, String>,
) -> Result<Vec<Vec<Held>>, String> {
  let manifest = |path| {
    let versions = manifest_versions(&read(path)?, crates).map_err(|err| format!("{path}: {err}"))?;
    Ok(versions.into_iter().map(|(held, _)| held).collect())
  };
  let lockfile = |path| locked_versions(&read(path)?, crates).map_err(|err| format!("{path}: {err}"));
  MANIFESTS.into_iter().map(manifest).chain(LOCKFILES.into_iter().map(lockfile)).collect()
}

/// Whether one of the files that `read` gives has an older version.
fn is_behind(request: &Request, read: impl Fn(&str) -> Result<String, String>) -> Result<bool, String> {
  Ok(versions_of(&request.crates, read)?.iter().flatten().any(|(_, version)| *version < request.version))
}

/// Whether no file of `new` has a crate at a lower version than the same file of `old`. A crate
/// that a file of `new` no longer has is not lowered.
fn keeps_versions(old: &[Vec<Held>], new: &[Vec<Held>]) -> bool {
  let highest =
    |file: &[(&str, Version)], name| file.iter().filter(|held| held.0 == name).map(|held| held.1.clone()).max();
  old
    .iter()
    .zip(new)
    .all(|(old, new)| old.iter().all(|(name, version)| highest(new, *name).is_none_or(|new| new >= *version)))
}

fn read_file(path: &str) -> Result<String, String> {
  fs::read_to_string(path).map_err(|err| format!("{path}: {err}"))
}

/// Runs `attempt` until it succeeds or the schedule ends, and waits between two attempts.
fn retry(
  mut schedule: BackoffSchedule,
  mut attempt: impl FnMut() -> Result<(), String>,
  mut wait: impl FnMut(Duration),
) -> Result<(), String> {
  loop {
    let Err(error) = attempt() else { return Ok(()) };
    let Some(delay) = schedule.next_delay_ms(None) else { return Err(error) };
    println!("{error}\nTrying again in {delay} ms.");
    wait(Duration::from_millis(delay));
  }
}

fn run(command: &mut Command) -> Result<String, String> {
  let Output { status, stdout, stderr } = command.output().map_err(|err| format!("{command:?}: {err}"))?;
  if !status.success() {
    return Err(format!("{command:?} ended with {status}: {}", String::from_utf8_lossy(&stderr).trim()));
  }
  String::from_utf8(stdout).map_err(|err| format!("{command:?}: {err}"))
}

fn raise_lockfile(path: &str, request: &Request) -> Result<(), String> {
  let behind = || locked_behind(&read_file(path)?, request).map_err(|err| format!("{path}: {err}"));
  let old = behind()?;
  if old.is_empty() {
    return Ok(());
  }
  let update = || {
    let mut cargo = Command::new("cargo");
    cargo.args(["update", "--manifest-path"]).arg(Path::new(path).with_extension("toml"));
    for name in &old {
      cargo.args(["-p", name]);
    }
    run(cargo.arg("--precise").arg(request.version.to_string())).map(drop)
  };
  retry(BackoffSchedule::new(INDEX_LAG), update, thread::sleep)?;
  let left = behind()?;
  if left.is_empty() {
    Ok(())
  } else {
    Err(format!("{path}: {left:?} did not reach version {}", request.version))
  }
}

fn prepare(request: &Request) -> Result<(), String> {
  let changed = is_behind(request, read_file)?;
  if changed {
    for path in MANIFESTS {
      let raised = raise_manifest(&read_file(path)?, request).map_err(|err| format!("{path}: {err}"))?;
      fs::write(path, raised).map_err(|err| format!("{path}: {err}"))?;
    }
    for path in LOCKFILES {
      raise_lockfile(path, request)?;
    }
  } else {
    println!("::notice::main already has {} {} or newer.", request.source.family, request.version);
  }
  let output = env::var("GITHUB_OUTPUT").map_err(|err| format!("GITHUB_OUTPUT: {err}"))?;
  let mut output = OpenOptions::new().append(true).open(output).map_err(|err| format!("GITHUB_OUTPUT: {err}"))?;
  writeln!(output, "changed={changed}").map_err(|err| format!("GITHUB_OUTPUT: {err}"))
}

/// Git in the checkout, with the token for the requests to GitHub.
struct Git {
  askpass: TempPath,
}

impl Git {
  fn new() -> Result<Self, String> {
    Ok(Self { askpass: askpass()? })
  }

  fn run(&self, args: &[&str]) -> Result<String, String> {
    let mut git = Command::new("git");
    run(
      git
        .args(["-c", "credential.helper="])
        .args(args)
        .env("GIT_ASKPASS", &self.askpass)
        .env("GIT_TERMINAL_PROMPT", "0"),
    )
  }
}

#[cfg(unix)]
fn askpass() -> Result<TempPath, String> {
  let error = |err| format!("write the helper for the credentials of Git: {err}");
  let executable = std::os::unix::fs::PermissionsExt::from_mode(0o700);
  let askpass = tempfile::Builder::new().permissions(executable).tempfile().map_err(error)?;
  fs::write(askpass.path(), ASKPASS).map_err(error)?;
  Ok(askpass.into_temp_path())
}

#[cfg(not(unix))]
fn askpass() -> Result<TempPath, String> {
  Err("sync-first-party-crates propose needs Unix, because Git gets the token from a shell script".into())
}

/// Compares the newest commit of the branch with the one that [`push`] makes. `log` is its author,
/// committer, subject, parents, and files, each on a line of its own.
fn branch_facts(log: &str, request: &Request, carries_request: bool, preserves_existing_bumps: bool) -> BranchFacts {
  let identity = format!("{AUTHOR} <{EMAIL}>");
  let mut lines = log.lines();
  let mut next = || lines.next().unwrap_or_default();
  BranchFacts {
    carries_request,
    own_author: next() == identity,
    own_committer: next() == identity,
    own_subject: next() == request.title(),
    parents: next().split_whitespace().count(),
    only_managed_files: lines
      .filter(|line| !line.is_empty())
      .all(|path| MANIFESTS.contains(&path) || LOCKFILES.contains(&path)),
    preserves_existing_bumps,
  }
}

/// The commit of the branch on GitHub and what it has, when there is a branch. The checkout has the
/// files that a push would bring.
fn remote_branch(git: &Git, request: &Request) -> Result<Option<(String, BranchFacts)>, String> {
  let reference = format!("refs/heads/{}", request.branch());
  if git.run(&["ls-remote", "origin", &reference])?.is_empty() {
    return Ok(None);
  }
  let local = "refs/remotes/origin/first-party-sync";
  git.run(&["fetch", "--quiet", "--no-tags", "--depth=2", "origin", &format!("+{reference}:{local}")])?;
  let commit = git.run(&["rev-parse", local])?.trim().to_owned();
  let read = |path: &str| git.run(&["show", &format!("{commit}:{path}")]);
  let carries_request = !is_behind(request, read)?;
  let crates = request.source.crates;
  let preserves_existing_bumps = keeps_versions(&versions_of(crates, read)?, &versions_of(crates, read_file)?);
  let log = git.run(&["log", "-1", "--name-only", "--format=%an <%ae>%n%cn <%ce>%n%s%n%P", &commit])?;
  let facts = branch_facts(&log, request, carries_request, preserves_existing_bumps);
  Ok(Some((commit, facts)))
}

/// Whether the branch has an open pull request. One from a fork can have a branch of the same name,
/// and does not count.
fn has_pull_request(branch: &str) -> Result<bool, String> {
  let mut gh = Command::new("gh");
  gh.args(["pr", "list", "--state", "open", "--base", "main", "--limit", "100", "--json", "isCrossRepository"]);
  let list = run(gh.args(["--head", branch]))?;
  let list: Vec<Value> = serde_json::from_str(&list).map_err(|err| format!("read the pull requests: {err}"))?;
  Ok(list.iter().any(|pull_request| pull_request["isCrossRepository"] == false))
}

fn push(git: &Git, request: &Request, expected: &str) -> Result<(), String> {
  let (branch, title) = (request.branch(), request.title());
  let files = MANIFESTS.iter().chain(&LOCKFILES);
  let (name, email) = (format!("user.name={AUTHOR}"), format!("user.email={EMAIL}"));
  let mut commit = vec!["-c", &name, "-c", &email, "commit", "--quiet", "--message", &title, "--"];
  commit.extend(files);
  git.run(&commit)?;
  // Somebody who pushed since the branch was read wins, and this run fails.
  let lease = format!("--force-with-lease=refs/heads/{branch}:{expected}");
  git.run(&["push", "--quiet", &lease, "origin", &format!("HEAD:refs/heads/{branch}")]).map(drop)
}

fn open_pull_request(request: &Request) -> Result<(), String> {
  let mut gh = Command::new("gh");
  gh.args(["pr", "create", "--draft", "--label", HOLD, "--base", "main", "--head", &request.branch()]);
  let url = run(gh.args(["--title", &request.title(), "--body", &request.body()]))?;
  println!("::notice::Opened {}", url.trim());
  Ok(())
}

fn propose(request: &Request) -> Result<(), String> {
  let git = Git::new()?;
  let files: Vec<&str> = MANIFESTS.into_iter().chain(LOCKFILES).collect();
  let changed = git.run(&[&["diff", "--name-only", "HEAD", "--"], &files[..]].concat())?;
  let (commit, facts) = remote_branch(&git, request)?.unzip();
  let branch = classify_branch(facts);
  let todo = next_step(!changed.is_empty(), branch, has_pull_request(&request.branch())?);
  println!("The branch {} is {branch:?}, from {facts:?}. Next step: {todo:?}.", request.branch());
  if todo == NextStep::Refuse {
    return Err(format!(
      "{} lacks a requested version, and a push would drop commits of somebody else or the version of a crate that \
       this request does not name, so it stays as it is. Raise the versions there by hand, or delete the branch and \
       run this workflow again for every crate",
      request.branch()
    ));
  }
  if matches!(todo, NextStep::PushBranch | NextStep::PushAndOpen) {
    push(&git, request, &commit.unwrap_or_default())?;
  }
  if matches!(todo, NextStep::OpenPullRequest | NextStep::PushAndOpen) {
    open_pull_request(request)?;
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let work = match args {
    | [command] if command == "prepare" => prepare,
    | [command] if command == "propose" => propose,
    | _ => return Err(USAGE.into()),
  };
  work(&Request::from_env()?)
}
