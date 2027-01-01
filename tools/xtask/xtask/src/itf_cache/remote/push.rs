// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache push` (#4084).

use std::{
  collections::BTreeMap,
  env,
  path::{Path, PathBuf},
};

use super::{
  content::{compress_blob, not_local, Catalogue, Trace},
  in_parallel,
  s3::Bucket,
  MIRROR_ASSET,
};

pub(super) struct PushOptions {
  pub(super) root:         PathBuf,
  /// Why there is no bucket, when there is none.
  pub(super) bucket:       Result<Bucket, String>,
  /// Uploads the snapshot after the blobs.
  pub(super) snapshot:     bool,
  /// Writes the snapshot to this file, or into this directory under its name on the mirror. Without
  /// `snapshot` nothing is uploaded.
  pub(super) snapshot_out: Option<PathBuf>,
}

/// Uploads the blobs that the bucket does not have, and the snapshot if asked to.
fn upload(options: &PushOptions, catalogue: &Catalogue, bucket: &Bucket) -> Result<(), String> {
  bucket.probe()?;
  let distinct: BTreeMap<&str, &Trace> = catalogue.traces.iter().map(|trace| (trace.hash.as_str(), trace)).collect();
  let blobs: Vec<&Trace> = distinct.into_values().collect();
  let uploaded = in_parallel(&blobs, |trace| {
    bucket.put_if_absent(&trace.blob_key(), || {
      let bytes = trace.read_local(&options.root)?.ok_or_else(|| not_local(trace))?;
      compress_blob(&bytes)
    })
  })?;
  let count = uploaded.iter().filter(|new| **new).count();
  println!("itf-cache push: {count} blob(s) uploaded, {} already there", blobs.len() - count);
  if options.snapshot {
    let key = catalogue.snapshot_key();
    let new = bucket.put_if_absent(&key, || catalogue.build_snapshot(&options.root, &env::temp_dir()))?;
    println!("itf-cache push: {key} {}", if new { "uploaded" } else { "already there" });
  }
  Ok(())
}

pub(super) fn run_push(options: &PushOptions) -> Result<(), String> {
  let catalogue = Catalogue::load(&options.root)?;
  if options.snapshot || options.snapshot_out.is_none() {
    let bucket = options.bucket.as_ref().map_err(|err| format!("itf-cache push: {err}"))?;
    upload(options, &catalogue, bucket)?;
  }
  if let Some(out) = &options.snapshot_out {
    let out = if out.is_dir() { out.join(catalogue.fill(MIRROR_ASSET)) } else { out.clone() };
    let dir = out.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let archive = catalogue.build_snapshot(&options.root, dir)?;
    archive.persist(&out).map_err(|err| format!("write {}: {err}", out.display()))?;
    println!("itf-cache push: wrote {} for {}", out.display(), catalogue.snapshot_key());
  }
  Ok(())
}
