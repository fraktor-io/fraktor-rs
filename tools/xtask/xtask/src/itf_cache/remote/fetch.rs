// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache fetch` (#4084).

use std::path::PathBuf;

use itf_cache_domain::{advance, source_verdict, SourceFacts, SourceVerdict};
use tempfile::NamedTempFile;

use super::{
  content::{decompress_blob, unpack_snapshot, Catalogue, Trace},
  curl::{send, Patience, Request, Transfer},
  in_parallel,
  s3::Bucket,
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

pub(super) struct FetchOptions {
  pub(super) root:       PathBuf,
  pub(super) offline:    bool,
  /// Why there is no bucket, when there is none.
  pub(super) bucket:     Result<Bucket, String>,
  /// `{quint_version}` and `{manifests_sha256}` stand for the names of the snapshot. Empty for no
  /// mirror.
  pub(super) mirror_url: String,
  pub(super) shard:      Option<Shard>,
}

fn download_target() -> Result<NamedTempFile, String> {
  NamedTempFile::new().map_err(|err| format!("create a temporary file: {err}"))
}

/// Stores what the bucket has of `wanted`, and returns the others. An object that the bucket does
/// not give out is a warning; one with other content is an error.
fn fetch_s3(
  options: &FetchOptions,
  catalogue: &Catalogue,
  bucket: &Bucket,
  wanted: Vec<Trace>,
) -> Result<Vec<Trace>, String> {
  let mut missing = wanted;
  if missing.len() >= SNAPSHOT_THRESHOLD {
    let (key, target) = (catalogue.snapshot_key(), download_target()?);
    match bucket.get(&key, target.path()) {
      | Ok(200) => missing = unpack_snapshot(&options.root, target.path(), missing, &key)?,
      | Ok(status) => eprintln!("warning[itf-cache-fetch]: {key}: status {status}; fetching blobs instead"),
      | Err(err) => eprintln!("warning[itf-cache-fetch]: {err}; fetching blobs instead"),
    }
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
  let url = options
    .mirror_url
    .replace("{quint_version}", &catalogue.quint_version)
    .replace("{manifests_sha256}", &catalogue.manifests_sha256);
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

/// The bucket, if it is configured and its health probe answers.
fn healthy_bucket(options: &FetchOptions) -> Option<&Bucket> {
  let probed = options.bucket.as_ref().map_err(Clone::clone).and_then(|bucket| bucket.probe().map(|()| bucket));
  probed.inspect_err(|err| eprintln!("warning[itf-cache-fetch]: S3 is not available: {err}")).ok()
}

pub(super) fn run_fetch(options: &FetchOptions) -> Result<(), String> {
  let catalogue = Catalogue::load(&options.root)?;
  let in_shard = |position: usize| options.shard.as_ref().is_none_or(|shard| position % shard.count == shard.index - 1);
  let selected: Vec<Trace> =
    catalogue.traces.iter().enumerate().filter(|(position, _)| in_shard(*position)).map(|(_, t)| t.clone()).collect();
  let local = in_parallel(&selected, |trace| Ok(trace.read_local(&options.root)?.is_some()))?;
  let total = selected.len();
  let mut missing: Vec<Trace> = selected.into_iter().zip(local).filter(|(_, l)| !l).map(|(trace, _)| trace).collect();
  let already_local = total - missing.len();

  let use_network = !options.offline && !missing.is_empty();
  let bucket = if use_network { healthy_bucket(options) } else { None };
  let mut facts = SourceFacts {
    already_local:    missing.is_empty(),
    offline:          options.offline,
    s3_available:     bucket.is_some(),
    mirror_available: !options.mirror_url.is_empty(),
  };
  // `advance` uses up the source that was asked, and the verdict on the rest names the next one.
  loop {
    let verdict = source_verdict(facts);
    missing = match (verdict, bucket) {
      | (SourceVerdict::NoOp, _) => break,
      | (SourceVerdict::FetchS3, Some(bucket)) => fetch_s3(options, &catalogue, bucket, missing)?,
      | (SourceVerdict::FetchMirror, _) => fetch_mirror(options, &catalogue, missing)?,
      | (SourceVerdict::FailMissing | SourceVerdict::FetchS3, _) => {
        for trace in &missing {
          eprintln!("[MISSING_TRACE] `{}` ({})", trace.path, trace.hash);
        }
        let reason = if options.offline { "`--offline` is set" } else { "no source has them" };
        return Err(format!("itf-cache fetch: {} of {total} trace(s) are missing: {reason}", missing.len()));
      },
    };
    facts = advance(facts, verdict, missing.is_empty());
  }
  println!("itf-cache fetch: ok ({} fetched, {already_local} already local)", total - already_local);
  Ok(())
}
