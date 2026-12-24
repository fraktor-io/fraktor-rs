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
pub struct CacheVerifier {
  repo_root: PathBuf,
  manifest_path: PathBuf,
  manifest: Manifest,
}

impl CacheVerifier {
  /// Opens a verifier rooted at `repo_root` using the default `itf-cache/manifest.json`.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError`] if the manifest cannot be read or fails schema validation.
  pub fn open(repo_root: &Path) -> Result<Self, CacheError> {
    Self::open_manifest(repo_root, &repo_root.join(Manifest::DEFAULT_REL_PATH))
  }

  /// Opens a verifier rooted at `repo_root` with an explicit manifest file path.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError`] if the manifest cannot be read or fails schema validation.
  pub fn open_manifest(repo_root: &Path, manifest_path: &Path) -> Result<Self, CacheError> {
    let manifest = Manifest::load(manifest_path)?;
    Ok(Self { repo_root: repo_root.to_path_buf(), manifest_path: manifest_path.to_path_buf(), manifest })
  }

  /// Finds the enclosing repository root by walking upward from `start` until
  /// `itf-cache/manifest.json` is located.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError::ManifestIo`] if no ancestor directory contains `itf-cache/manifest.json`.
  pub fn discover_repo_root(start: &Path) -> Result<PathBuf, CacheError> {
    let mut current = start.to_path_buf();
    loop {
      if current.join(Manifest::DEFAULT_REL_PATH).is_file() {
        return Ok(current);
      }
      if !current.pop() {
        return Err(CacheError::ManifestIo {
          path: start.display().to_string(),
          detail: format!("could not find `{}` in any ancestor directory", Manifest::DEFAULT_REL_PATH),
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
    let entry = self.manifest.entries.get(entry_id).ok_or_else(|| CacheError::UnknownEntry {
      entry_id: entry_id.to_owned(),
      manifest: self.manifest_path.display().to_string(),
    })?;
    verify_entry_on_disk(&self.repo_root, entry_id, entry)
  }

  /// Returns a reference to the parsed manifest.
  #[must_use]
  pub const fn manifest(&self) -> &Manifest {
    &self.manifest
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
