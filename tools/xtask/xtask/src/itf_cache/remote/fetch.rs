// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache fetch` (#4084).

use std::{
  cell::OnceCell,
  collections::{BTreeMap, BTreeSet},
  env, fs,
  io::{self, Write},
  path::{Path, PathBuf},
};

use itf_cache_domain::{advance, source_verdict, SourceFacts, SourceVerdict};
use serde_json::Value;
use tempfile::{NamedTempFile, TempDir};

use super::{
  content::{decompress_blob, unpack_snapshot, Catalogue, Trace},
  curl::{send, Patience, Request, Transfer},
  in_parallel,
  s3::Bucket,
  MIRROR_ASSET,
};
use crate::{
  itf_cache::{
    domain::{compute_sha256_hex, DEFAULT_MANIFEST_DIR_REL},
    generate::regenerate_trace,
    manifest_dir::load_manifests,
  },
  mbt_replay_policy::git_diff::{git_cmd, resolve_base},
};

/// From this number of missing traces on, the snapshot is tried before the blobs.
const SNAPSHOT_THRESHOLD: usize = 256;

/// Part `index` of `count` equal parts of the traces, from 1.
pub(super) struct Shard {
  index: usize,
  count: usize,
}

impl Shard {
  pub(super) fn parse(text: &str) -> Result<Self, String> {
    let parts = text.split_once('/').and_then(|(k, n)| Some((k.parse().ok()?, n.parse().ok()?)));
    match parts {
      | Some((index, count)) if 1 <= index && index <= count => Ok(Self { index, count }),
      | _ => Err(format!("`--shard` must be `<K>/<N>` with 1 <= K <= N, got `{text}`")),
    }
  }
}

/// Which objects of the bucket may serve a trace.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Objects {
  /// The snapshot when many traces are missing, and blobs for the rest.
  Any,
  /// The snapshot alone.
  Snapshot,
  /// Blobs alone.
  Blobs,
}

/// Whose snapshot has the traces that did not change, when the checkout's own one is missing
/// (#4205).
pub(super) enum Seed {
  Off,
  /// The commit on which the run of CI or the branch is based.
  Detected,
  /// The commit of `--seed-base`.
  Commit(String),
}

/// Runs Quint for the traces that no source has (#4205).
pub(super) struct Generation {
  pub(super) quint_bin: Option<String>,
}

pub(super) struct FetchOptions {
  pub(super) root:          PathBuf,
  pub(super) offline:       bool,
  /// A snapshot that is there already, or the directory that holds it and nothing else (#4205).
  pub(super) from_snapshot: Option<PathBuf>,
  /// Why there is no bucket, when there is none.
  pub(super) bucket:        Result<Bucket, String>,
  pub(super) objects:       Objects,
  /// `{quint_version}` and `{manifests_sha256}` stand for the names of the snapshot. Empty for no
  /// mirror.
  pub(super) mirror_url:    String,
  pub(super) shard:         Option<Shard>,
  pub(super) seed:          Seed,
  /// Without it, a trace that no source has is an error.
  pub(super) generation:    Option<Generation>,
}

/// Why a fetch failed.
pub(super) enum FetchFailure {
  /// No source had these traces.
  Missing { traces: Vec<Trace>, total: usize, offline: bool },
  /// Anything else.
  Fault(String),
}

impl From<String> for FetchFailure {
  fn from(fault: String) -> Self {
    Self::Fault(fault)
  }
}

impl FetchFailure {
  /// Names every missing trace on stderr and returns the error in one line.
  pub(super) fn report(self) -> String {
    match self {
      | Self::Fault(fault) => fault,
      | Self::Missing { traces, total, offline } => {
        report_missing(&traces);
        let reason = if offline { "`--offline` is set" } else { "no source has them" };
        format!("{} of {total} trace(s) are missing: {reason}", traces.len())
      },
    }
  }
}

pub(super) fn report_missing(traces: &[Trace]) {
  for trace in traces {
    eprintln!("[MISSING_TRACE] `{}` ({})", trace.path, trace.hash);
  }
}

/// The traces that a fetch was asked for, which are all local now.
pub(super) struct Fetched {
  pub(super) traces:        Vec<Trace>,
  pub(super) already_local: usize,
}

fn is_commit_id(text: &str) -> bool {
  text.len() == 40 && text.bytes().all(|byte| byte.is_ascii_hexdigit()) && text.bytes().any(|byte| byte != b'0')
}

/// The standard output of a `git` command that only reads, or `None` when it fails.
fn git_output(root: &Path, args: &[&str]) -> Option<Vec<u8>> {
  git_cmd(root, args).ok().filter(|output| output.status.success()).map(|output| output.stdout)
}

fn first_parent(root: &Path) -> Option<String> {
  let commit = String::from_utf8(git_output(root, &["cat-file", "commit", "HEAD"])?).ok()?;
  commit.lines().take_while(|line| !line.is_empty()).find_map(|line| line.strip_prefix("parent ")).map(str::to_owned)
}

/// The commits on which the run is based, the nearest first. A snapshot of `main` exists for each
/// commit of `main` that was pushed last, and the event names it.
fn detected_bases(root: &Path) -> Vec<String> {
  let event = env::var("GITHUB_EVENT_PATH").ok().and_then(|path| fs::read(path).ok());
  let event: Value = event.and_then(|text| serde_json::from_slice(&text).ok()).unwrap_or_default();
  let named = |value: &Value| value.as_str().map(str::to_owned);
  let bases = match env::var("GITHUB_EVENT_NAME").unwrap_or_default().as_str() {
    | "push" => vec![named(&event["before"])],
    | "merge_group" => vec![named(&event["merge_group"]["base_sha"])],
    | "pull_request" => vec![first_parent(root), named(&event["pull_request"]["base"]["sha"])],
    | _ => vec![resolve_base(root, None, false).ok().flatten()],
  };
  bases.into_iter().flatten().filter(|base| is_commit_id(base)).collect()
}

/// The manifests of `commit`, read from Git without a change of the working tree.
fn catalogue_of(root: &Path, commit: &str) -> Result<Catalogue, String> {
  let commitish = format!("{commit}^{{commit}}");
  let resolve = || git_output(root, &["rev-parse", "--verify", "--quiet", "--end-of-options", &commitish]);
  let is_shallow = || git_output(root, &["rev-parse", "--is-shallow-repository"]).is_some_and(|text| text == b"true\n");
  // The checkout of CI has one commit. In a full clone this would cut the history.
  if resolve().is_none() && is_commit_id(commit) && is_shallow() {
    git_output(root, &["fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--depth=1", "origin", commit]);
  }
  let id = resolve().ok_or_else(|| format!("no commit `{commit}`"))?;
  let id = String::from_utf8_lossy(&id).trim().to_owned();
  let files = git_output(root, &["archive", "--format=tar", &id, "--", DEFAULT_MANIFEST_DIR_REL, "package.json"])
    .ok_or_else(|| format!("commit {id} has no ITF manifests"))?;
  let dir = TempDir::new().map_err(|err| format!("create a temporary directory: {err}"))?;
  tar::Archive::new(files.as_slice())
    .unpack(dir.path())
    .map_err(|err| format!("unpack the manifests of {id}: {err}"))?;
  Catalogue::load(dir.path())
}

/// The manifests of the base commit, read at most once and only when traces are missing.
struct Base<'a> {
  options: &'a FetchOptions,
  own_key: String,
  found:   OnceCell<Vec<Catalogue>>,
}

impl Base<'_> {
  /// The manifests of the first base that has another snapshot than the checkout and names one of
  /// the `missing` traces.
  fn naming(&self, missing: &[Trace]) -> Result<Option<&Catalogue>, String> {
    if self.found.get().is_none() {
      // Nobody else sets the cell, so the value is always taken.
      drop(self.found.set(self.load()?));
    }
    let wanted: BTreeSet<&str> = missing.iter().map(|trace| trace.hash.as_str()).collect();
    let names_one = |base: &&Catalogue| base.traces.iter().any(|trace| wanted.contains(trace.hash.as_str()));
    Ok(self.found.get().into_iter().flatten().find(names_one))
  }

  fn load(&self) -> Result<Vec<Catalogue>, String> {
    let root = self.options.root.as_path();
    let loaded = match &self.options.seed {
      | Seed::Off => Vec::new(),
      | Seed::Commit(commit) => vec![catalogue_of(root, commit).map_err(|err| format!("`--seed-base`: {err}"))?],
      | Seed::Detected => {
        let warn = |err: &String| eprintln!("warning[itf-cache-fetch]: no base snapshot: {err}");
        detected_bases(root).iter().filter_map(|base| catalogue_of(root, base).inspect_err(warn).ok()).collect()
      },
    };
    Ok(loaded.into_iter().filter(|base| base.snapshot_key() != self.own_key).collect())
  }
}

/// The archive at `path`, which must have the name that `push --snapshot-out` gives the snapshot of
/// these manifests. The name of another file may come from anywhere, so it stays out of the
/// message.
fn given_snapshot(path: &Path, catalogue: &Catalogue) -> Result<PathBuf, String> {
  let name = catalogue.fill(MIRROR_ASSET);
  let refused =
    |found: &str| format!("[UNEXPECTED_SNAPSHOT] {}: expected `{name}` alone, found {found}", path.display());
  let failed = |err: io::Error| refused(&err.to_string());
  let archive = if path.is_dir() {
    let files = fs::read_dir(path).and_then(Iterator::collect::<io::Result<Vec<_>>>).map_err(failed)?;
    match files.as_slice() {
      | [file] => file.path(),
      | _ => return Err(refused(&format!("{} entries", files.len()))),
    }
  } else {
    path.to_owned()
  };
  if archive.file_name() != Some(name.as_ref()) {
    return Err(refused("another name"));
  }
  // A link could lead to any file of the host.
  if !fs::symlink_metadata(&archive).map_err(failed)?.is_file() {
    return Err(refused("no regular file"));
  }
  Ok(archive)
}

fn download_target() -> Result<NamedTempFile, String> {
  NamedTempFile::new().map_err(|err| format!("create a temporary file: {err}"))
}

/// Stores what the bucket has of `wanted`, and returns the others. An object that the bucket does
/// not give out is a warning; one with other content is an error.
fn fetch_s3(
  options: &FetchOptions,
  catalogue: &Catalogue,
  base: &Base<'_>,
  bucket: &Bucket,
  wanted: Vec<Trace>,
) -> Result<Vec<Trace>, String> {
  let mut missing = wanted;
  let asks_snapshot = |missing: &[Trace]| match options.objects {
    | Objects::Any => missing.len() >= SNAPSHOT_THRESHOLD,
    | Objects::Snapshot => true,
    | Objects::Blobs => false,
  };
  let take_snapshot = |key: String, missing: Vec<Trace>| {
    let target = download_target()?;
    match bucket.get(&key, target.path()) {
      | Ok(200) => return unpack_snapshot(&options.root, target.path(), missing, &key),
      | Ok(status) => eprintln!("warning[itf-cache-fetch]: {key}: status {status}"),
      | Err(err) => eprintln!("warning[itf-cache-fetch]: {err}"),
    }
    Ok(missing)
  };
  if asks_snapshot(&missing) {
    missing = take_snapshot(catalogue.snapshot_key(), missing)?;
  }
  // One object instead of thousands of blobs, when the manifests are newer than the last snapshot.
  if asks_snapshot(&missing) {
    if let Some(base) = base.naming(&missing)? {
      missing = take_snapshot(base.snapshot_key(), missing)?;
    }
  }
  if options.objects == Objects::Snapshot {
    return Ok(missing);
  }
  let stored = in_parallel(&missing, |trace| {
    let (key, target) = (trace.blob_key(), download_target()?);
    match bucket.get(&key, target.path()) {
      | Ok(200) => {
        trace.store(&options.root, &decompress_blob(target.path(), &key)?, &key)?;
        return Ok(true);
      },
      | Ok(status) => eprintln!("warning[itf-cache-fetch]: {key}: status {status}"),
      | Err(err) => eprintln!("warning[itf-cache-fetch]: {err}"),
    }
    Ok(false)
  })?;
  Ok(missing.into_iter().zip(stored).filter(|(_, stored)| !stored).map(|(trace, _)| trace).collect())
}

/// Stores what the snapshot of the mirror has of `wanted`, and returns the others.
fn fetch_mirror(options: &FetchOptions, catalogue: &Catalogue, wanted: Vec<Trace>) -> Result<Vec<Trace>, String> {
  let url = catalogue.fill(&options.mirror_url);
  let target = download_target()?;
  let transfer = Transfer::Download(target.path());
  match send(&Request { url: &url, headers: &[], transfer, patience: Patience::Transfer, redirects: true }) {
    | Ok(200) => unpack_snapshot(&options.root, target.path(), wanted, &url),
    | Ok(status) => {
      eprintln!("warning[itf-cache-fetch]: {url}: status {status}");
      Ok(wanted)
    },
    | Err(err) => {
      eprintln!("warning[itf-cache-fetch]: {err}");
      Ok(wanted)
    },
  }
}

/// Lets Quint write the traces of `wanted`. Bytes with another hash than the manifest says are an
/// error, and neither they nor a manifest are written.
fn generate(options: &FetchOptions, generation: &Generation, wanted: &[Trace]) -> Result<(), String> {
  let manifest = load_manifests(&options.root, DEFAULT_MANIFEST_DIR_REL)?.manifest;
  let entries: BTreeMap<&str, _> =
    manifest.entries.iter().map(|(id, entry)| (entry.trace.as_str(), (id, entry))).collect();
  println!("itf-cache fetch: no source has {} trace(s), so quint generates them", wanted.len());
  in_parallel(wanted, |trace| {
    let (id, entry) = entries.get(trace.path.as_str()).ok_or_else(|| format!("no manifest names `{}`", trace.path))?;
    let bytes = regenerate_trace(&options.root, generation.quint_bin.as_deref(), id, entry)?;
    trace.store(&options.root, &bytes, &format!("quint for `{id}`")).map_err(|err| {
      format!(
        "{err}. Quint cannot repeat a mutant that was made from an edited spec without `mutant_edits` in its entry, \
         or a trace that holds the time of its run. Publish it, or renew the entry with `xtask itf-cache generate`"
      )
    })
  })
  .map(|_| ())
}

/// The bucket, if it is configured and its health probe answers.
fn healthy_bucket(options: &FetchOptions) -> Option<&Bucket> {
  let probed = options.bucket.as_ref().map_err(Clone::clone).and_then(|bucket| bucket.probe().map(|()| bucket));
  probed.inspect_err(|err| eprintln!("warning[itf-cache-fetch]: S3 is not available: {err}")).ok()
}

/// With `defer_to`, traces that no source has are no error: their number goes to this file as the
/// step output `missing`, and a later step without credentials generates them or fails (#4205).
pub(super) fn run_fetch(options: &FetchOptions, defer_to: Option<&Path>) -> Result<(), String> {
  let report = |missing: usize| match defer_to {
    | Some(path) => fs::OpenOptions::new()
      .create(true)
      .append(true)
      .open(path)
      .and_then(|mut file| writeln!(file, "missing={missing}"))
      .map_err(|err| format!("itf-cache fetch: write {}: {err}", path.display())),
    | None => Ok(()),
  };
  match fetch(options) {
    | Ok(Fetched { traces, already_local }) => {
      report(0)?;
      println!("itf-cache fetch: ok ({} fetched, {already_local} already local)", traces.len() - already_local);
      Ok(())
    },
    | Err(FetchFailure::Missing { traces, total, .. }) if defer_to.is_some() => {
      report(traces.len())?;
      println!("itf-cache fetch: {} of {total} trace(s) are still missing and left to the next step", traces.len());
      Ok(())
    },
    | Err(failure) => Err(format!("itf-cache fetch: {}", failure.report())),
  }
}

/// What the checkout has of a trace.
enum Local {
  Absent,
  Recorded,
  /// The file has other bytes than the manifest says, with this SHA-256.
  Altered(String),
}

fn look_at(root: &Path, trace: &Trace) -> Result<Local, String> {
  let path = root.join(&trace.path);
  match fs::read(&path).map(|bytes| compute_sha256_hex(&bytes)) {
    | Ok(found) if found == trace.hash => Ok(Local::Recorded),
    | Ok(found) => Ok(Local::Altered(found)),
    // A link without its target cannot be read either, but it is there.
    | Err(err) if err.kind() == io::ErrorKind::NotFound && fs::symlink_metadata(&path).is_err() => Ok(Local::Absent),
    | Err(err) => Err(format!("read `{}`: {err}", trace.path)),
  }
}

/// The traces of `wanted` that the checkout lacks. A file with other bytes than its manifest says
/// is an error and stays as it is, because a fetched one in its place would hide that the two
/// disagree (#4205).
fn still_missing(root: &Path, wanted: Vec<Trace>) -> Result<Vec<Trace>, String> {
  let found = in_parallel(&wanted, |trace| look_at(root, trace))?;
  let (mut missing, mut altered) = (Vec::new(), Vec::new());
  for (trace, local) in wanted.into_iter().zip(found) {
    match local {
      | Local::Absent => missing.push(trace),
      | Local::Recorded => {},
      | Local::Altered(found) => altered.push(format!(
        "\n[HASH_MISMATCH] `{}`: the local file has the SHA-256 {found}, but its manifest says {}",
        trace.path, trace.hash
      )),
    }
  }
  if altered.is_empty() {
    return Ok(missing);
  }
  Err(format!(
    "{} local trace(s) differ from their manifests and were not changed. Renew the entry with `xtask itf-cache \
     generate`, or delete the file to fetch the recorded one:{}",
    altered.len(),
    altered.concat()
  ))
}

/// Brings every selected trace into `options.root`.
pub(super) fn fetch(options: &FetchOptions) -> Result<Fetched, FetchFailure> {
  let catalogue = Catalogue::load(&options.root)?;
  let in_shard = |position: usize| options.shard.as_ref().is_none_or(|shard| position % shard.count == shard.index - 1);
  let selected: Vec<Trace> =
    catalogue.traces.iter().enumerate().filter(|(position, _)| in_shard(*position)).map(|(_, t)| t.clone()).collect();
  let total = selected.len();
  let mut missing = still_missing(&options.root, selected.clone())?;
  let already_local = total - missing.len();
  if let Some(path) = &options.from_snapshot {
    let archive = given_snapshot(path, &catalogue)?;
    missing = unpack_snapshot(&options.root, &archive, missing, &catalogue.fill(MIRROR_ASSET))?;
  }

  let use_network = !options.offline && !missing.is_empty();
  let bucket = if use_network { healthy_bucket(options) } else { None };
  let mut facts = SourceFacts {
    already_local:    missing.is_empty(),
    offline:          options.offline,
    s3_available:     bucket.is_some(),
    mirror_available: !options.mirror_url.is_empty(),
    seed_available:   !options.mirror_url.is_empty() && !matches!(options.seed, Seed::Off),
    may_generate:     options.generation.is_some(),
  };
  let base = Base { options, own_key: catalogue.snapshot_key(), found: OnceCell::new() };
  // `advance` uses up the source that was asked, and the verdict on the rest names the next one.
  loop {
    let verdict = source_verdict(facts);
    missing = match (verdict, bucket) {
      | (SourceVerdict::NoOp, _) => break,
      | (SourceVerdict::FetchS3, Some(bucket)) => fetch_s3(options, &catalogue, &base, bucket, missing)?,
      | (SourceVerdict::FetchMirror, _) => fetch_mirror(options, &catalogue, missing)?,
      | (SourceVerdict::SeedMirror, _) => match base.naming(&missing)? {
        | Some(base) => fetch_mirror(options, base, missing)?,
        | None => missing,
      },
      | (SourceVerdict::Generate, _) => {
        if let Some(generation) = &options.generation {
          generate(options, generation, &missing)?;
        }
        still_missing(&options.root, missing)?
      },
      | (SourceVerdict::FailMissing | SourceVerdict::FetchS3, _) => {
        return Err(FetchFailure::Missing { traces: missing, total, offline: options.offline });
      },
    };
    facts = advance(facts, verdict, missing.is_empty());
  }
  Ok(Fetched { traces: selected, already_local })
}
