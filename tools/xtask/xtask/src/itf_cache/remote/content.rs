// SPDX-License-Identifier: Apache-2.0
//! The objects of the remote ITF trace cache (#4084): one blob for each trace, and a snapshot of
//! all traces. The name of every object follows from its content.

use std::{
  collections::BTreeMap,
  fs::{self, File},
  io::{self, BufReader, BufWriter, Read, Write},
  path::Path,
};

use serde_json::Value;
use tempfile::NamedTempFile;

use crate::itf_cache::{
  domain::{compute_framed_hash, compute_sha256_hex, validate_entry_schema, DEFAULT_MANIFEST_DIR_REL},
  manifest_dir::{load_manifests, read_manifest_dir},
};

const MANIFESTS_DOMAIN_TAG: &[u8] = b"fraktor-itf-manifests-v1\n";
const MEMBER_SUFFIX: &str = ".itf.json";
const COMPRESSION_LEVEL: i32 = 9;
/// More than any trace has, so that a small object cannot fill the memory.
const MAX_TRACE_BYTES: u64 = 256 << 20;

/// A trace that the manifests name.
#[derive(Clone, Debug)]
pub(super) struct Trace {
  /// The repository-relative path.
  pub(super) path: String,
  /// The SHA-256 of the uncompressed JSON.
  pub(super) hash: String,
}

impl Trace {
  pub(super) fn blob_key(&self) -> String {
    format!("v1/blobs/{}.itf.json.zst", self.hash)
  }

  /// The bytes of the local file, or `None` when it is missing or differs from the manifest.
  pub(super) fn read_local(&self, root: &Path) -> Result<Option<Vec<u8>>, String> {
    match fs::read(root.join(&self.path)) {
      | Ok(bytes) => Ok((compute_sha256_hex(&bytes) == self.hash).then_some(bytes)),
      | Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
      | Err(err) => Err(format!("read `{}`: {err}", self.path)),
    }
  }

  /// Puts `bytes` in the place of the local file in one step, after checking them against the hash.
  pub(super) fn store(&self, root: &Path, bytes: &[u8], origin: &str) -> Result<(), String> {
    let found = compute_sha256_hex(bytes);
    if found != self.hash {
      return Err(format!(
        "[HASH_MISMATCH] {origin}: SHA-256 {found} is not the {} of `{}`; nothing was written for it",
        self.hash, self.path
      ));
    }
    let target = root.join(&self.path);
    let written = target.parent().ok_or_else(|| io::Error::other("no parent directory")).and_then(|parent| {
      fs::create_dir_all(parent)?;
      let mut file = temp_file_in(parent)?;
      file.write_all(bytes)?;
      file.persist(&target).map_err(|err| err.error)
    });
    written.map(|_| ()).map_err(|err| format!("write `{}`: {err}", self.path))
  }
}

/// A temporary file with the permissions of an ordinary one.
fn temp_file_in(dir: &Path) -> io::Result<NamedTempFile> {
  let mut builder = tempfile::Builder::new();
  #[cfg(unix)]
  builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o644));
  builder.prefix(".itf-cache-").tempfile_in(dir)
}

/// The traces of all manifests, in the order of their paths, and the names that depend on them.
pub(super) struct Catalogue {
  pub(super) traces:           Vec<Trace>,
  pub(super) quint_version:    String,
  /// Covers the path and the content of every manifest.
  pub(super) manifests_sha256: String,
}

impl Catalogue {
  pub(super) fn load(root: &Path) -> Result<Self, String> {
    let loaded = load_manifests(root, DEFAULT_MANIFEST_DIR_REL)?;
    loaded.require_valid_layout()?;
    let mut traces = Vec::new();
    for (entry_id, entry) in &loaded.manifest.entries {
      if let Some(issue) = validate_entry_schema(entry_id, entry, true).first() {
        return Err(issue.to_string());
      }
      traces.push(Trace { path: entry.trace.clone(), hash: entry.itf_json_hash.clone() });
    }
    traces.sort_by(|a, b| a.path.cmp(&b.path));
    let texts = read_manifest_dir(root, DEFAULT_MANIFEST_DIR_REL)?.texts;
    let files =
      texts.into_iter().map(|(stem, text)| (format!("{DEFAULT_MANIFEST_DIR_REL}/{stem}.json"), text.into_bytes()));
    let manifests_sha256 = compute_framed_hash(MANIFESTS_DOMAIN_TAG, &files.collect());
    Ok(Self { traces, quint_version: quint_version(root)?, manifests_sha256 })
  }

  pub(super) fn snapshot_key(&self) -> String {
    format!("v1/snapshots/quint-{}/{}.tar.zst", self.quint_version, self.manifests_sha256)
  }

  /// `template` with the names of the snapshot in the place of `{quint_version}` and
  /// `{manifests_sha256}`.
  pub(super) fn fill(&self, template: &str) -> String {
    template.replace("{quint_version}", &self.quint_version).replace("{manifests_sha256}", &self.manifests_sha256)
  }

  /// Writes the archive of all traces into `dir`. Equal manifests give equal bytes: the members are
  /// sorted by hash and carry no time and no owner.
  pub(super) fn build_snapshot(&self, root: &Path, dir: &Path) -> Result<NamedTempFile, String> {
    let failed = |err: io::Error| format!("write snapshot in {}: {err}", dir.display());
    let file = temp_file_in(dir).map_err(failed)?;
    let encoder = zstd::stream::write::Encoder::new(BufWriter::new(&file), COMPRESSION_LEVEL).map_err(failed)?;
    let mut archive = tar::Builder::new(encoder);
    let distinct: BTreeMap<&str, &Trace> = self.traces.iter().map(|trace| (trace.hash.as_str(), trace)).collect();
    for (hash, trace) in distinct {
      let bytes = trace.read_local(root)?.ok_or_else(|| not_local(trace))?;
      let mut header = tar::Header::new_gnu();
      header.set_size(bytes.len() as u64);
      header.set_mode(0o644);
      archive.append_data(&mut header, format!("{hash}{MEMBER_SUFFIX}"), bytes.as_slice()).map_err(failed)?;
    }
    let encoder = archive.into_inner().map_err(failed)?;
    encoder.finish().and_then(|mut writer| writer.flush()).map_err(failed)?;
    Ok(file)
  }
}

pub(super) fn not_local(trace: &Trace) -> String {
  format!("[NOT_LOCAL] `{}` is missing or differs from its manifest; generate or fetch it first", trace.path)
}

/// The version of Quint that `package.json` pins.
fn quint_version(root: &Path) -> Result<String, String> {
  let text = fs::read_to_string(root.join("package.json")).map_err(|err| format!("read package.json: {err}"))?;
  let package: Value = serde_json::from_str(&text).map_err(|err| format!("parse package.json: {err}"))?;
  let version = package["devDependencies"]["@informalsystems/quint"].as_str().unwrap_or_default();
  if version.is_empty() || !version.chars().all(|c| c.is_ascii_alphanumeric() || "-.".contains(c)) {
    return Err(format!("package.json must pin one version of @informalsystems/quint, got `{version}`"));
  }
  Ok(version.to_owned())
}

/// Reads a trace to its end.
fn read_bounded(reader: impl Read, origin: &str) -> Result<Vec<u8>, String> {
  let mut bytes = Vec::new();
  let read = reader.take(MAX_TRACE_BYTES + 1).read_to_end(&mut bytes);
  read.map_err(|err| format!("[DAMAGED_OBJECT] {origin}: {err}"))?;
  if bytes.len() as u64 > MAX_TRACE_BYTES {
    return Err(format!("[DAMAGED_OBJECT] {origin}: more than {MAX_TRACE_BYTES} bytes"));
  }
  Ok(bytes)
}

pub(super) fn compress_blob(bytes: &[u8]) -> Result<NamedTempFile, String> {
  let failed = |err: io::Error| format!("compress trace: {err}");
  let file = NamedTempFile::new().map_err(failed)?;
  zstd::stream::copy_encode(bytes, file.as_file(), COMPRESSION_LEVEL).map_err(failed)?;
  Ok(file)
}

pub(super) fn decompress_blob(path: &Path, origin: &str) -> Result<Vec<u8>, String> {
  let decoder = File::open(path).and_then(zstd::stream::read::Decoder::new);
  read_bounded(decoder.map_err(|err| format!("[DAMAGED_OBJECT] {origin}: {err}"))?, origin)
}

/// Stores every trace of `wanted` that the snapshot holds, and returns the others.
///
/// A member is found by the hash in its name. Its path comes from the manifests, so an archive
/// cannot choose where a file goes.
pub(super) fn unpack_snapshot(
  root: &Path,
  archive: &Path,
  wanted: Vec<Trace>,
  origin: &str,
) -> Result<Vec<Trace>, String> {
  let damaged = |err: io::Error| format!("[DAMAGED_OBJECT] {origin}: {err}");
  let mut missing: BTreeMap<String, Vec<Trace>> = BTreeMap::new();
  for trace in wanted {
    missing.entry(trace.hash.clone()).or_default().push(trace);
  }
  let decoder = File::open(archive).and_then(|file| zstd::stream::read::Decoder::new(BufReader::new(file)));
  let mut archive = tar::Archive::new(decoder.map_err(damaged)?);
  for member in archive.entries().map_err(damaged)? {
    let member = member.map_err(damaged)?;
    let name = String::from_utf8_lossy(&member.path_bytes()).into_owned();
    let Some(traces) = name.strip_suffix(MEMBER_SUFFIX).and_then(|hash| missing.remove(hash)) else {
      continue;
    };
    let origin = format!("{origin}, member {name}");
    let bytes = read_bounded(member, &origin)?;
    for trace in traces {
      trace.store(root, &bytes, &origin)?;
    }
  }
  Ok(missing.into_values().flatten().collect())
}
