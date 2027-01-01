// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache round-trip` (#4112): fetches the traces into an empty directory from one source
//! and compares them with the checkout.

use std::{
  fs,
  path::{Path, PathBuf},
};

use tempfile::TempDir;

use super::{
  content::Trace,
  fetch::{fetch, report_missing, FetchFailure, FetchOptions, Fetched, Objects, Shard},
  in_parallel,
  s3::Bucket,
};
use crate::itf_cache::{domain::DEFAULT_MANIFEST_DIR_REL, manifest_dir::read_manifest_dir};

/// The only source of a round trip. A fetch may replace one source by another with a warning, so a
/// round trip over all of them would not say which ones work.
#[derive(Clone, Copy)]
pub(super) enum Mode {
  S3Snapshot,
  S3Blobs,
  Mirror,
  /// No source. The fetch must fail because the traces are missing.
  NegativeControl,
}

impl Mode {
  pub(super) fn parse(text: &str) -> Result<Self, String> {
    match text {
      | "s3-snapshot" => Ok(Self::S3Snapshot),
      | "s3-blobs" => Ok(Self::S3Blobs),
      | "mirror" => Ok(Self::Mirror),
      | "negative-control" => Ok(Self::NegativeControl),
      | _ => Err(format!("`--mode` must be s3-snapshot, s3-blobs, mirror, or negative-control, got `{text}`")),
    }
  }

  fn name(self) -> &'static str {
    match self {
      | Self::S3Snapshot => "s3-snapshot",
      | Self::S3Blobs => "s3-blobs",
      | Self::Mirror => "mirror",
      | Self::NegativeControl => "negative-control",
    }
  }
}

pub(super) struct RoundTripOptions {
  /// The checkout that has the traces.
  pub(super) root:       PathBuf,
  pub(super) mode:       Mode,
  /// Why there is no bucket, when there is none.
  pub(super) bucket:     Result<Bucket, String>,
  pub(super) mirror_url: String,
  pub(super) shard:      Option<Shard>,
}

/// A new directory with what a fetch reads, the manifests and `package.json`, and no trace.
fn empty_root(checkout: &Path) -> Result<TempDir, String> {
  let root = TempDir::new().map_err(|err| format!("create a temporary directory: {err}"))?;
  let manifests = root.path().join(DEFAULT_MANIFEST_DIR_REL);
  let texts = read_manifest_dir(checkout, DEFAULT_MANIFEST_DIR_REL)?.texts;
  let copied = fs::create_dir_all(&manifests)
    .and_then(|()| texts.iter().try_for_each(|(stem, text)| fs::write(manifests.join(format!("{stem}.json")), text)))
    .and_then(|()| fs::copy(checkout.join("package.json"), root.path().join("package.json")));
  copied.map_err(|err| format!("copy the manifests and package.json: {err}"))?;
  Ok(root)
}

fn compare(checkout: &Path, fetched: &Path, traces: &[Trace]) -> Result<(), String> {
  if traces.is_empty() {
    return Err("no trace was selected, so nothing was proven".to_owned());
  }
  in_parallel(traces, |trace| {
    let read = |root: &Path| fs::read(root.join(&trace.path)).map_err(|err| format!("read `{}`: {err}", trace.path));
    if read(checkout)? == read(fetched)? {
      Ok(())
    } else {
      Err(format!("[ROUND_TRIP_MISMATCH] `{}`: the fetched bytes differ from the checkout", trace.path))
    }
  })
  .map(|_| ())
}

fn round_trip(options: RoundTripOptions) -> Result<String, String> {
  let RoundTripOptions { root: checkout, mode, bucket, mirror_url, shard } = options;
  let empty = empty_root(&checkout)?;
  let unused = || Err("this round trip leaves it out".to_owned());
  let (bucket, objects, mirror_url) = match mode {
    | Mode::S3Snapshot => (Ok(bucket?), Objects::Snapshot, String::new()),
    | Mode::S3Blobs => (Ok(bucket?), Objects::Blobs, String::new()),
    | Mode::Mirror => (unused(), Objects::Any, mirror_url),
    | Mode::NegativeControl => (unused(), Objects::Any, String::new()),
  };
  let root = empty.path().to_owned();
  let outcome = fetch(&FetchOptions { root, offline: false, bucket, objects, mirror_url, shard });
  match (mode, outcome) {
    | (Mode::NegativeControl, Err(FetchFailure::Missing { traces, total, .. })) if traces.len() == total => {
      report_missing(&traces);
      Ok(format!("{total} trace(s) are missing without a source, as expected"))
    },
    | (Mode::NegativeControl, Ok(_)) => Err("the fetch passed without a source".to_owned()),
    | (_, Err(failure)) => Err(failure.report()),
    | (_, Ok(Fetched { traces, .. })) => {
      compare(&checkout, empty.path(), &traces)?;
      Ok(format!("{} trace(s) fetched, each equal to the checkout", traces.len()))
    },
  }
}

pub(super) fn run_round_trip(options: RoundTripOptions) -> Result<(), String> {
  let label = format!("itf-cache round-trip ({})", options.mode.name());
  let passed = round_trip(options).map_err(|err| format!("{label}: {err}"))?;
  println!("{label}: ok ({passed})");
  Ok(())
}
