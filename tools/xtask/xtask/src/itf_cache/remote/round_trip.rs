// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache round-trip` (#4112): fetches the traces into an empty directory from one source
//! and checks them against the manifests and against the traces that the checkout has (#4205).

use std::{
  fs, io,
  path::{Path, PathBuf},
};

use tempfile::TempDir;

use super::{
  content::Trace,
  fetch::{fetch, report_missing, FetchFailure, FetchOptions, Fetched, Objects, Seed, Shard},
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
  /// The checkout with the manifests. It may have traces.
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

/// Reads every trace again and compares it with the hash of its manifest, and with the file of the
/// checkout if there is one. Returns the number of these files.
fn compare(checkout: &Path, fetched: &Path, traces: &[Trace]) -> Result<usize, String> {
  if traces.is_empty() {
    return Err("no trace was selected, so nothing was proven".to_owned());
  }
  let compared = in_parallel(traces, |trace| {
    let differs =
      |from: &str| format!("[ROUND_TRIP_MISMATCH] `{}`: the fetched bytes differ from the {from}", trace.path);
    let bytes = trace.read_local(fetched)?.ok_or_else(|| differs("manifest"))?;
    match fs::read(checkout.join(&trace.path)) {
      | Ok(tracked) if tracked == bytes => Ok(true),
      | Ok(_) => Err(differs("checkout")),
      | Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
      | Err(err) => Err(format!("read `{}`: {err}", trace.path)),
    }
  })?;
  Ok(compared.into_iter().filter(|in_checkout| *in_checkout).count())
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
  // A base snapshot or Quint would hide that the source lacks a trace.
  let (seed, generation) = (Seed::Off, None);
  let (offline, from_snapshot) = (false, None);
  let outcome =
    fetch(&FetchOptions { root, offline, from_snapshot, bucket, objects, mirror_url, shard, seed, generation });
  match (mode, outcome) {
    | (Mode::NegativeControl, Err(FetchFailure::Missing { traces, total, .. })) if traces.len() == total => {
      report_missing(&traces);
      Ok(format!("{total} trace(s) are missing without a source, as expected"))
    },
    | (Mode::NegativeControl, Ok(_)) => Err("the fetch passed without a source".to_owned()),
    | (_, Err(failure)) => Err(failure.report()),
    | (_, Ok(Fetched { traces, .. })) => {
      let tracked = compare(&checkout, empty.path(), &traces)?;
      let fetched = traces.len();
      Ok(
        if tracked == fetched {
          format!("{fetched} trace(s) fetched, each equal to the checkout")
        } else {
          format!("{fetched} trace(s) fetched, each equal to its manifest, and {tracked} also to the checkout")
        },
      )
    },
  }
}

pub(super) fn run_round_trip(options: RoundTripOptions) -> Result<(), String> {
  let label = format!("itf-cache round-trip ({})", options.mode.name());
  let passed = round_trip(options).map_err(|err| format!("{label}: {err}"))?;
  println!("{label}: ok ({passed})");
  Ok(())
}
