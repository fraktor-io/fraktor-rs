// SPDX-License-Identifier: Apache-2.0
//! The manifest files of the ITF trace cache, one `itf-cache/manifests/<spec_stem>.json` for each
//! directory `itf-cache/traces/<spec_stem>/` (#3889).

use std::{
  collections::{btree_map::Entry, BTreeMap, BTreeSet},
  fmt, fs, io,
  path::Path,
};

use itf_cache_domain::{
  layout_verdict, placement_verdict, validate_schema_version, LayoutFacts, LayoutVerdict, PlacementVerdict,
  LEGACY_MANIFEST_REL, TRACE_DIR_REL,
};
use serde::{
  de::{self, MapAccess, Visitor},
  Deserializer,
};

use super::{
  domain::{Manifest, ManifestEntry, VerificationIssue, SCHEMA_VERSION},
  layout_issue::LayoutIssue,
};

/// The content of a manifest directory before it is parsed.
pub(crate) struct ManifestDir {
  /// The text of each `<spec_stem>.json`, by spec stem.
  pub(crate) texts:  BTreeMap<String, String>,
  /// The names of everything else.
  pub(crate) strays: Vec<String>,
}

/// The entries of all manifest files, with the faults of their layout.
pub(crate) struct LoadedManifests {
  /// The entries of every file. Mutant guards and coverage compare entries of one spec, which may
  /// belong to more than one stem.
  pub(crate) manifest: Manifest,
  pub(crate) facts:    LayoutFacts,
  pub(crate) issues:   Vec<LayoutIssue>,
}

impl LoadedManifests {
  /// Reports every trace file that no entry names.
  pub(crate) fn check_orphan_traces(&mut self, root: &Path) -> Result<(), String> {
    let mut files = Vec::new();
    collect_files(root, TRACE_DIR_REL, &mut files)?;
    let named: BTreeSet<&str> = self.manifest.entries.values().map(|entry| entry.trace.as_str()).collect();
    for trace in files {
      if !named.contains(trace.as_str()) {
        self.facts.orphan_traces += 1;
        self.issues.push(LayoutIssue::OrphanTrace { trace });
      }
    }
    Ok(())
  }

  /// Fails with every fault of the layout.
  pub(crate) fn require_valid_layout(&self) -> Result<(), String> {
    if layout_verdict(self.facts) == LayoutVerdict::Valid {
      return Ok(());
    }
    Err(self.issues.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n"))
  }
}

/// Reads the files of the manifest directory `dir_rel`.
pub(crate) fn read_manifest_dir(root: &Path, dir_rel: &str) -> Result<ManifestDir, String> {
  let dir = root.join(dir_rel);
  let read_error = |err: io::Error| format!("read manifest directory {}: {err}", dir.display());
  let mut found = ManifestDir { texts: BTreeMap::new(), strays: Vec::new() };
  for item in fs::read_dir(&dir).map_err(read_error)? {
    let item = item.map_err(read_error)?;
    let name = item.file_name();
    let stem = name.to_str().and_then(|name| name.strip_suffix(".json")).filter(|stem| !stem.is_empty());
    match stem {
      | Some(stem) if item.file_type().map_err(read_error)?.is_file() => {
        let path = item.path();
        let text = fs::read_to_string(&path).map_err(|err| format!("read manifest {}: {err}", path.display()))?;
        found.texts.insert(stem.to_owned(), text);
      },
      | _ => found.strays.push(name.to_string_lossy().into_owned()),
    }
  }
  found.strays.sort();
  Ok(found)
}

/// Loads every manifest file of `dir_rel` and checks that each one is owned by its spec stem.
pub(crate) fn load_manifests(root: &Path, dir_rel: &str) -> Result<LoadedManifests, String> {
  let dir = read_manifest_dir(root, dir_rel)?;
  let legacy_manifest_present = match fs::symlink_metadata(root.join(LEGACY_MANIFEST_REL)) {
    | Ok(_) => true,
    | Err(err) if err.kind() == io::ErrorKind::NotFound => false,
    | Err(err) => return Err(format!("look for `{LEGACY_MANIFEST_REL}`: {err}")),
  };
  let mut issues = Vec::new();
  if legacy_manifest_present {
    issues.push(LayoutIssue::LegacyManifest);
  }
  let strays = dir.strays.iter().map(|name| LayoutIssue::StrayFile { path: format!("{dir_rel}/{name}") });
  issues.extend(strays);
  if dir.texts.is_empty() {
    issues.push(LayoutIssue::NoManifests { dir: dir_rel.to_owned() });
  }
  let mut facts = LayoutFacts {
    legacy_manifest_present,
    manifest_files: count(dir.texts.len()),
    stray_files: count(dir.strays.len()),
    empty_manifests: 0,
    foreign_entries: 0,
    duplicate_entries: 0,
    orphan_traces: 0,
  };
  let mut entries = BTreeMap::new();
  for (stem, text) in &dir.texts {
    let path = format!("{dir_rel}/{stem}.json");
    let manifest: Manifest = serde_json::from_str(text).map_err(|err| format!("parse manifest {path}: {err}"))?;
    if !validate_schema_version(manifest.schema_version) {
      let issue = VerificationIssue::InvalidSchemaVersion { found: manifest.schema_version };
      return Err(format!("{issue} in `{path}`"));
    }
    if manifest.entries.is_empty() {
      facts.empty_manifests += 1;
      issues.push(LayoutIssue::EmptyManifest { path: path.clone() });
    }
    for (entry_id, entry) in manifest.entries {
      if let Some(issue) = placement_issue(&path, stem, &entry_id, &entry) {
        facts.foreign_entries += 1;
        issues.push(issue);
      }
      match entries.entry(entry_id) {
        | Entry::Occupied(known) => {
          facts.duplicate_entries += 1;
          issues.push(LayoutIssue::DuplicateEntry { path: path.clone(), entry_id: known.key().clone() });
        },
        | Entry::Vacant(free) => {
          free.insert(entry);
        },
      }
    }
  }
  Ok(LoadedManifests { manifest: Manifest { schema_version: SCHEMA_VERSION, entries }, facts, issues })
}

/// The manifest file of `dir_rel` that owns `entry_id`, with the entries of `manifest` that belong
/// into it.
pub(crate) fn owning_manifest(
  dir_rel: &str,
  manifest: &Manifest,
  entry_id: &str,
) -> Result<(String, Manifest), String> {
  let (stem, _) = entry_id.split_once('/').ok_or_else(|| format!("entry `{entry_id}` has no spec stem"))?;
  let prefix = format!("{stem}/");
  let owned = manifest.entries.range(prefix.clone()..).take_while(|(id, _)| id.starts_with(&prefix));
  let entries = owned.map(|(id, entry)| (id.clone(), entry.clone())).collect();
  Ok((format!("{dir_rel}/{stem}.json"), Manifest { schema_version: manifest.schema_version, entries }))
}

fn placement_issue(path: &str, stem: &str, entry_id: &str, entry: &ManifestEntry) -> Option<LayoutIssue> {
  match placement_verdict(stem.as_bytes(), entry_id.as_bytes(), entry.trace.as_bytes()) {
    | PlacementVerdict::Owned => None,
    | PlacementVerdict::ForeignEntry => Some(LayoutIssue::ForeignEntry {
      path:     path.to_owned(),
      stem:     stem.to_owned(),
      entry_id: entry_id.to_owned(),
    }),
    | PlacementVerdict::ForeignTrace => Some(LayoutIssue::ForeignTrace {
      path:     path.to_owned(),
      stem:     stem.to_owned(),
      entry_id: entry_id.to_owned(),
      trace:    entry.trace.clone(),
    }),
  }
}

/// Reads the entries of a manifest file and rejects an entry ID that occurs twice. `BTreeMap` alone
/// keeps the last one, which hides the other.
pub(super) fn distinct_entries<'de, D: Deserializer<'de>>(
  from: D,
) -> Result<BTreeMap<String, ManifestEntry>, D::Error> {
  struct Entries;

  impl<'de> Visitor<'de> for Entries {
    type Value = BTreeMap<String, ManifestEntry>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a map of manifest entries")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
      let mut entries = BTreeMap::new();
      while let Some((entry_id, entry)) = map.next_entry::<String, ManifestEntry>()? {
        if entries.contains_key(&entry_id) {
          return Err(de::Error::custom(format!("duplicate entry ID `{entry_id}`")));
        }
        entries.insert(entry_id, entry);
      }
      Ok(entries)
    }
  }

  from.deserialize_map(Entries)
}

/// Collects the repository-relative path of every file under `dir_rel`, in order. A directory that
/// does not exist holds none, because `[MISSING_TRACE]` reports each entry then.
pub(super) fn collect_files(root: &Path, dir_rel: &str, files: &mut Vec<String>) -> Result<(), String> {
  let items = match fs::read_dir(root.join(dir_rel)) {
    | Ok(items) => items,
    | Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
    | Err(err) => return Err(format!("read trace directory `{dir_rel}`: {err}")),
  };
  let mut found = Vec::new();
  for item in items {
    let item = item.map_err(|err| format!("read trace directory `{dir_rel}`: {err}"))?;
    let kind = item.file_type().map_err(|err| format!("inspect {}: {err}", item.path().display()))?;
    found.push((format!("{dir_rel}/{}", item.file_name().to_string_lossy()), kind.is_dir()));
  }
  found.sort();
  for (path, is_dir) in found {
    if is_dir {
      collect_files(root, &path, files)?;
    } else {
      files.push(path);
    }
  }
  Ok(())
}

fn count(len: usize) -> u32 {
  u32::try_from(len).unwrap_or(u32::MAX)
}
