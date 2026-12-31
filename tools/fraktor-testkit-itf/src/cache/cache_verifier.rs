// SPDX-License-Identifier: Apache-2.0

use std::{
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use super::{qnt_closure::is_safe_rel_path, CacheError, Manifest, ManifestEntry, QntClosure, Sha256Digest};

#[cfg(test)]
#[path = "cache_verifier_test.rs"]
mod tests;

/// Verifies dual `(qnt_closure_hash, itf_json_hash)` bindings and loads verified ITF trace bytes.
///
/// A lookup reads only the manifest file of the spec stem that the entry ID names.
pub struct CacheVerifier {
  repo_root: PathBuf,
}

impl CacheVerifier {
  /// Opens a verifier rooted at `repo_root`, which holds the directory `itf-cache/manifests`.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError::ManifestIo`] if the manifest directory does not exist.
  pub fn open(repo_root: &Path) -> Result<Self, CacheError> {
    let manifests = repo_root.join(Manifest::DIR_REL_PATH);
    if !manifests.is_dir() {
      return Err(CacheError::ManifestIo {
        path: manifests.display().to_string(),
        detail: "is not a directory".to_owned(),
      });
    }
    Ok(Self { repo_root: repo_root.to_path_buf() })
  }

  /// Finds the enclosing repository root by walking upward from `start` until the directory
  /// `itf-cache/manifests` is located.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError::ManifestIo`] if no ancestor directory contains `itf-cache/manifests`.
  pub fn discover_repo_root(start: &Path) -> Result<PathBuf, CacheError> {
    let mut current = start.to_path_buf();
    loop {
      if current.join(Manifest::DIR_REL_PATH).is_dir() {
        return Ok(current);
      }
      if !current.pop() {
        return Err(CacheError::ManifestIo {
          path: start.display().to_string(),
          detail: format!("could not find `{}` in any ancestor directory", Manifest::DIR_REL_PATH),
        });
      }
    }
  }

  /// Looks up `entry_id`, verifies BOTH `qnt_closure_hash` and `itf_json_hash`, and returns the
  /// verified cached ITF JSON trace bytes on success.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError`] immediately if the entry is unknown, any `.qnt` file or trace file is
  /// missing, the `.qnt` closure drifted, or the `.itf.json` file was tampered with.
  pub fn verify_and_load_trace(&self, entry_id: &str) -> Result<Vec<u8>, CacheError> {
    self.verify_and_load_entry(entry_id).map(|(_, trace_bytes)| trace_bytes)
  }

  /// Does the same as [`Self::verify_and_load_trace`] and returns the manifest entry as well.
  ///
  /// # Errors
  ///
  /// Returns the errors of [`Self::verify_and_load_trace`].
  pub fn verify_and_load_entry(&self, entry_id: &str) -> Result<(ManifestEntry, Vec<u8>), CacheError> {
    let unknown =
      |manifest: &str| CacheError::UnknownEntry { entry_id: entry_id.to_owned(), manifest: manifest.to_owned() };
    let manifest_rel = Manifest::owning_rel_path(entry_id).ok_or_else(|| unknown(Manifest::DIR_REL_PATH))?;
    let manifest_path = self.repo_root.join(&manifest_rel);
    if !manifest_path.exists() {
      return Err(unknown(&manifest_rel));
    }
    let entry = Manifest::load(&manifest_path)?.entries.remove(entry_id).ok_or_else(|| unknown(&manifest_rel))?;
    let trace_bytes = verify_entry_on_disk(&self.repo_root, entry_id, &entry)?;
    Ok((entry, trace_bytes))
  }
}

fn verify_entry_on_disk(repo_root: &Path, entry_id: &str, entry: &ManifestEntry) -> Result<Vec<u8>, CacheError> {
  if !is_safe_rel_path(&entry.trace) || !entry.trace.ends_with(".json") {
    return Err(CacheError::InvalidManifest {
      detail: format!("entry `{entry_id}` has unsafe or non-.json trace path `{}`", entry.trace),
    });
  }
  if !Sha256Digest::is_valid_hex(&entry.qnt_closure_hash) {
    return Err(CacheError::InvalidManifest {
      detail: format!("entry `{entry_id}` has malformed qnt_closure_hash `{}`", entry.qnt_closure_hash),
    });
  }
  if !Sha256Digest::is_valid_hex(&entry.itf_json_hash) {
    return Err(CacheError::InvalidManifest {
      detail: format!("entry `{entry_id}` has malformed itf_json_hash `{}`", entry.itf_json_hash),
    });
  }

  let closure = QntClosure::collect(repo_root, entry_id, &entry.spec)?;
  let actual_qnt_hash = closure.sha256_hex();
  if actual_qnt_hash != entry.qnt_closure_hash {
    return Err(CacheError::QntDrift {
      entry_id: entry_id.to_owned(),
      spec: entry.spec.clone(),
      expected: entry.qnt_closure_hash.clone(),
      actual: actual_qnt_hash,
    });
  }

  let trace_bytes = match fs::read(repo_root.join(&entry.trace)) {
    | Ok(bytes) => bytes,
    | Err(err) if err.kind() == ErrorKind::NotFound => {
      return Err(CacheError::MissingTrace { entry_id: entry_id.to_owned(), trace: entry.trace.clone() });
    },
    | Err(err) => {
      return Err(CacheError::ManifestIo { path: entry.trace.clone(), detail: err.to_string() });
    },
  };

  let actual_trace_hash = Sha256Digest::hash_hex(&trace_bytes);
  if actual_trace_hash != entry.itf_json_hash {
    return Err(CacheError::TraceTamper {
      entry_id: entry_id.to_owned(),
      trace: entry.trace.clone(),
      expected: entry.itf_json_hash.clone(),
      actual: actual_trace_hash,
    });
  }

  Ok(trace_bytes)
}
