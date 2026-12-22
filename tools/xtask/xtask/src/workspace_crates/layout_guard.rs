// SPDX-License-Identifier: Apache-2.0
//! Stage 4 crate-layout and old-path reference guard (#2183), extending `workspace_crates`.
//!
//! Known limits: only literal `fraktor*` paths directly under `crates/` in indexed files without
//! NUL bytes are scanned (UTF-16, NUL-containing, escaped, joined, split, backslash, prefix-less,
//! symlink-target, and non-`crates/` workspace member paths are not matched).

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::Path,
  process::{Command, Stdio},
};

use serde::Deserialize;
use xtask_domain::crate_layout::{
  expected_crate_dir, guard_verdict, member_verdict, ref_verdict, tracked_path_verdict, GuardVerdict, MemberVerdict,
  RefVerdict, TrackedPathVerdict,
};

use super::{find_crate_for_path, WorkspaceCrate};

/// Relative path of the allowlist for indexed files that intentionally retain old flat paths.
pub const ALLOWLIST_REL: &str = "tools/xtask/old-crate-paths.json";

const OLD_PATH_PREFIX: &str = concat!("crates/", "fraktor");
const OLD_PATH_PREFIX_BYTES: &[u8] = OLD_PATH_PREFIX.as_bytes();
const WEB_HOSTS: [&[u8]; 2] = [b"crates.io/", b"lib.rs/"];
const VALID_CATEGORIES: [&str; 4] = ["historical", "non-repo-url", "normalized-key", "test-input"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowlistFile {
  entries: Vec<AllowlistEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowlistEntry {
  path:           String,
  category:       String,
  reason:         String,
  old_path_lines: usize,
}

struct AllowlistInfo {
  category:       String,
  old_path_lines: usize,
}

/// Output of `check_all_old_path_refs`: violations plus `normalized-key` debt entries.
pub struct OldPathRefsReport {
  pub violations:      Vec<String>,
  pub normalized_keys: Vec<(String, usize)>,
}

/// Summary of a crate-layout guard run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuardSummary {
  pub member_count:   usize,
  pub indexed_files:  usize,
  pub allowlist_size: usize,
}

struct FileRefScan {
  line_count: usize,
  first_line: usize,
  raw_old:    String,
  pkg:        String,
}

struct RefViolations {
  unlisted: Vec<String>,
  stale:    Vec<String>,
  count:    Vec<String>,
}

/// Lists files in the Git index (`git ls-files -z --cached`). Fails if the index is empty.
pub fn list_indexed_files(root: &Path) -> Result<BTreeSet<String>, String> {
  let output = Command::new("git")
    .args(["ls-files", "-z", "--cached"])
    .current_dir(root)
    .stdin(Stdio::null())
    .output()
    .map_err(|err| format!("git ls-files failed in {}: {err}", root.display()))?;
  if !output.status.success() {
    return Err(format!(
      "git ls-files failed in {}: {}",
      root.display(),
      String::from_utf8_lossy(&output.stderr).trim()
    ));
  }
  let listed = String::from_utf8(output.stdout).map_err(|err| format!("git ls-files non-UTF-8 output: {err}"))?;
  let files: BTreeSet<String> = listed.split('\0').filter(|p| !p.is_empty()).map(|p| p.replace('\\', "/")).collect();
  if files.is_empty() {
    return Err(format!("git index is empty in {} (0 tracked files)", root.display()));
  }
  Ok(files)
}

fn grep_old_path_candidates(root: &Path) -> Result<BTreeSet<String>, String> {
  let output = Command::new("git")
    .args(["grep", "--no-color", "-lIz", "--cached", "-F", OLD_PATH_PREFIX])
    .current_dir(root)
    .stdin(Stdio::null())
    .output()
    .map_err(|err| format!("git grep failed in {}: {err}", root.display()))?;
  let stderr = String::from_utf8_lossy(&output.stderr);
  if !stderr.trim().is_empty() {
    return Err(format!("git grep failed in {}: {}", root.display(), stderr.trim()));
  }
  match output.status.code() {
    | Some(0) => {
      let listed = String::from_utf8(output.stdout).map_err(|err| format!("git grep non-UTF-8 output: {err}"))?;
      Ok(listed.split('\0').filter(|p| !p.is_empty()).map(|p| p.replace('\\', "/")).collect())
    },
    | Some(1) => Ok(BTreeSet::new()),
    | _ => Err(format!("git grep failed in {} (status {:?})", root.display(), output.status.code())),
  }
}

fn load_allowlist(path: &Path) -> Result<BTreeMap<String, AllowlistInfo>, String> {
  let raw = fs::read_to_string(path).map_err(|err| format!("failed to read {}: {err}", path.display()))?;
  let parsed: AllowlistFile =
    serde_json::from_str(&raw).map_err(|err| format!("invalid JSON in {}: {err}", path.display()))?;
  let mut map = BTreeMap::new();
  let mut prev: Option<String> = None;
  for entry in parsed.entries {
    if entry.path.trim().is_empty() || entry.path.starts_with('/') || entry.path.contains('\\') {
      return Err(format!("{ALLOWLIST_REL}: invalid allowlist path `{}`", entry.path));
    }
    if !VALID_CATEGORIES.contains(&entry.category.as_str()) {
      return Err(format!(
        "{ALLOWLIST_REL}: invalid category `{}` for `{}` (expected one of: {})",
        entry.category,
        entry.path,
        VALID_CATEGORIES.join(", ")
      ));
    }
    if entry.reason.trim().is_empty() {
      return Err(format!("{ALLOWLIST_REL}: empty reason for `{}`", entry.path));
    }
    if entry.old_path_lines == 0 {
      return Err(format!("{ALLOWLIST_REL}: `old_path_lines` for `{}` must be >= 1", entry.path));
    }
    if let Some(last) = &prev {
      if &entry.path < last {
        return Err(format!("{ALLOWLIST_REL}: entries must be sorted by path (`{}` comes after `{last}`)", entry.path));
      }
    }
    let info = AllowlistInfo { category: entry.category, old_path_lines: entry.old_path_lines };
    if map.insert(entry.path.clone(), info).is_some() {
      return Err(format!("{ALLOWLIST_REL}: duplicate allowlist entry `{}`", entry.path));
    }
    prev = Some(entry.path);
  }
  Ok(map)
}

fn existing_replacement_dir(root: &Path, pkg_name: &str, by_name: &BTreeMap<&str, &str>) -> Option<String> {
  let candidate = by_name.get(pkg_name).map(|dir| (*dir).to_owned()).or_else(|| expected_crate_dir(pkg_name))?;
  root.join(&candidate).is_dir().then_some(candidate)
}

fn is_host_boundary(prefix: &[u8]) -> bool {
  match prefix.last() {
    | None => true,
    | Some(b'/') => prefix.ends_with(b"//"),
    | Some(&b) => !(b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'\\')),
  }
}

fn preceded_by_web_host(line: &[u8], pos: usize) -> bool {
  let before = &line[..pos];
  WEB_HOSTS.iter().any(|host| {
    if before.len() < host.len() || !before[before.len() - host.len()..].eq_ignore_ascii_case(host) {
      return false;
    }
    let mut start = before.len() - host.len();
    if before[..start].ends_with(b".") {
      // Allow subdomain prefixes such as `https://static.crates.io/crates/...`.
      while start > 0 && (before[start - 1].is_ascii_alphanumeric() || matches!(before[start - 1], b'-' | b'.')) {
        start -= 1;
      }
    }
    is_host_boundary(&before[..start])
  })
}

fn find_non_web_match(line: &[u8]) -> Option<usize> {
  let needle = OLD_PATH_PREFIX_BYTES;
  let mut offset = 0;
  while offset + needle.len() <= line.len() {
    let rel = line[offset..].windows(needle.len()).position(|w| w == needle)?;
    let pos = offset + rel;
    if !preceded_by_web_host(line, pos) {
      return Some(pos);
    }
    offset = pos + needle.len();
  }
  None
}

fn scan_bytes_for_old_paths(bytes: &[u8]) -> Option<FileRefScan> {
  if bytes.contains(&0) {
    return None;
  }
  let mut line_count = 0usize;
  let mut first: Option<(usize, String, String)> = None;
  for (idx, raw_line) in bytes.split(|&b| b == b'\n').enumerate() {
    let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
    if let Some(pos) = find_non_web_match(line) {
      line_count += 1;
      if first.is_none() {
        let after_crates = &line[pos + b"crates/".len()..];
        let pkg_len =
          after_crates.iter().take_while(|b| b.is_ascii_alphanumeric() || matches!(**b, b'-' | b'_' | b'*')).count();
        let pkg = String::from_utf8_lossy(&after_crates[..pkg_len]).into_owned();
        first = Some((idx + 1, format!("crates/{pkg}"), pkg));
      }
    }
  }
  first.map(|(first_line, raw_old, pkg)| FileRefScan { line_count, first_line, raw_old, pkg })
}

fn read_regular_file_scan(root: &Path, rel: &str) -> Result<Option<FileRefScan>, String> {
  let full = root.join(rel);
  let meta = match fs::symlink_metadata(&full) {
    | Ok(m) => m,
    | Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
    | Err(err) => return Err(format!("{rel}: {err}")),
  };
  if !meta.file_type().is_file() {
    return Ok(None);
  }
  let bytes = match fs::read(&full) {
    | Ok(b) => b,
    | Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
    | Err(err) => return Err(format!("failed to read {rel}: {err}")),
  };
  Ok(scan_bytes_for_old_paths(&bytes))
}

fn scan_old_path_refs(
  root: &Path,
  indexed: &BTreeSet<String>,
  grep_hits: &BTreeSet<String>,
  allowlist: &BTreeMap<String, AllowlistInfo>,
  by_name: &BTreeMap<&str, &str>,
) -> Result<RefViolations, String> {
  let mut candidates: BTreeSet<&str> = BTreeSet::new();
  for path in grep_hits {
    if !indexed.contains(path) {
      return Err(format!("git grep returned path not in index: `{path}`"));
    }
    candidates.insert(path.as_str());
  }
  for listed in allowlist.keys() {
    candidates.insert(listed.as_str());
  }

  let mut unlisted = Vec::new();
  let mut stale = Vec::new();
  let mut count = Vec::new();

  for path in candidates {
    let scan = if indexed.contains(path) { read_regular_file_scan(root, path)? } else { None };
    let expected_lines = allowlist.get(path).map(|info| info.old_path_lines);
    let actual_lines = scan.as_ref().map_or(0, |s| s.line_count);
    let verdict = ref_verdict(scan.is_some(), expected_lines.is_some(), expected_lines == Some(actual_lines));
    match verdict {
      | RefVerdict::Clean | RefVerdict::Allowed => {},
      | RefVerdict::UnlistedReference => {
        if let Some(hit) = scan {
          let hint = existing_replacement_dir(root, &hit.pkg, by_name)
            .map(|new_dir| format!("; use `{new_dir}` instead"))
            .unwrap_or_default();
          unlisted.push(format!(
            "crate-layout: {path}:{}: old crate path `{}` is not allowlisted{hint} (#2183)",
            hit.first_line, hit.raw_old
          ));
        }
      },
      | RefVerdict::StaleAllowlistEntry => {
        stale.push(format!(
          "crate-layout: stale allowlist entry `{path}` in `{ALLOWLIST_REL}` (no longer references an old crate path; remove it) (#2183)"
        ));
      },
      | RefVerdict::CountMismatch => {
        if let Some(expected) = expected_lines {
          count.push(format!(
            "crate-layout: {path}: old crate path line count mismatch (found {actual_lines} line(s), allowlist `{ALLOWLIST_REL}` expects {expected}) (#2183)"
          ));
        }
      },
    }
  }

  Ok(RefViolations { unlisted, stale, count })
}

/// Checks workspace member layout, stray indexed paths under `crates/`, and old-path references
/// using already-loaded workspace product crates.
pub fn check_layout_guard_with_crates(
  root: &Path,
  crates: &[WorkspaceCrate],
) -> Result<(GuardSummary, Vec<String>), String> {
  let indexed = list_indexed_files(root)?;
  let grep_hits = grep_old_path_candidates(root)?;
  let allowlist_path = root.join(ALLOWLIST_REL);
  let (allowlist, missing_allowlist) =
    if allowlist_path.is_file() { (load_allowlist(&allowlist_path)?, false) } else { (BTreeMap::new(), true) };
  let mut violations = evaluate_layout_guard(root, crates, &indexed, &grep_hits, &allowlist)?;
  if missing_allowlist {
    violations.push(format!("crate-layout: missing allowlist file `{ALLOWLIST_REL}` (#2183)"));
  }
  let summary =
    GuardSummary { member_count: crates.len(), indexed_files: indexed.len(), allowlist_size: allowlist.len() };
  Ok((summary, violations))
}

fn evaluate_layout_guard(
  root: &Path,
  crates: &[WorkspaceCrate],
  indexed: &BTreeSet<String>,
  grep_hits: &BTreeSet<String>,
  allowlist: &BTreeMap<String, AllowlistInfo>,
) -> Result<Vec<String>, String> {
  let by_name: BTreeMap<&str, &str> = crates.iter().map(|c| (c.name.as_str(), c.rel_dir.as_str())).collect();

  let mut member_violations = Vec::new();
  for krate in crates {
    let expected = expected_crate_dir(&krate.name);
    let matches = expected.as_deref() == Some(krate.rel_dir.as_str());
    match member_verdict(expected.is_some(), matches) {
      | MemberVerdict::Valid => {},
      | MemberVerdict::InvalidPackageName => {
        member_violations.push(format!(
          "crate-layout: workspace crate `{}` at `{}` does not match `fraktor-<group>` or `fraktor-<group>-<role>` (#2183)",
          krate.name, krate.rel_dir
        ));
      },
      | MemberVerdict::WrongDirectory => {
        if let Some(target) = expected {
          member_violations.push(format!(
            "crate-layout: workspace crate `{}` lives at `{}`; move it to `{target}` (#2183)",
            krate.name, krate.rel_dir
          ));
        }
      },
    }
  }

  let mut stray_violations = Vec::new();
  for path in indexed.iter().filter(|p| p.starts_with("crates/")) {
    let in_member = find_crate_for_path(crates, path).is_some();
    let rest = &path["crates/".len()..];
    let (first_seg, tail) = rest.split_once('/').map_or((rest, ""), |(a, b)| (a, b));
    let replacement = if in_member { None } else { existing_replacement_dir(root, first_seg, &by_name) };
    match tracked_path_verdict(in_member, replacement.is_some()) {
      | TrackedPathVerdict::InWorkspaceMember => {},
      | TrackedPathVerdict::StrayWithReplacement => {
        if let Some(new_dir) = replacement {
          let suggested = if tail.is_empty() { new_dir } else { format!("{new_dir}/{tail}") };
          stray_violations.push(format!(
            "crate-layout: stray tracked path `{path}` belongs to no workspace member; move it to `{suggested}` (#2183)"
          ));
        }
      },
      | TrackedPathVerdict::StrayUnknown => {
        stray_violations
          .push(format!("crate-layout: stray tracked path `{path}` belongs to no workspace member (#2183)"));
      },
    }
  }

  let refs = scan_old_path_refs(root, indexed, grep_hits, allowlist, &by_name)?;

  let verdict = guard_verdict(
    member_violations.is_empty(),
    stray_violations.is_empty(),
    refs.unlisted.is_empty(),
    refs.stale.is_empty(),
    refs.count.is_empty(),
  );

  match verdict {
    | GuardVerdict::Pass => Ok(Vec::new()),
    | GuardVerdict::Fail => {
      let mut all = Vec::new();
      all.extend(member_violations);
      all.extend(stray_violations);
      all.extend(refs.unlisted);
      all.extend(refs.stale);
      all.extend(refs.count);
      Ok(all)
    },
  }
}

/// Scans every indexed file in the repository for old crate-path references and allowlist
/// consistency (#2183), used by `xtask md-links` so docs-only PRs cover non-Markdown files too
/// (`website/`, `tools/doc-semantic-verify/`, `.github/CODEOWNERS`). When the allowlist file is
/// absent, every indexed file with an old path is rejected as unlisted (clean trees with no old
/// paths pass).
pub fn check_all_old_path_refs(root: &Path) -> Result<OldPathRefsReport, String> {
  let indexed = list_indexed_files(root)?;
  let grep_hits = grep_old_path_candidates(root)?;
  let allowlist_path = root.join(ALLOWLIST_REL);
  let allowlist = if allowlist_path.is_file() { load_allowlist(&allowlist_path)? } else { BTreeMap::new() };
  let empty_crates = BTreeMap::new();
  let refs = scan_old_path_refs(root, &indexed, &grep_hits, &allowlist, &empty_crates)?;
  let mut violations = Vec::new();
  violations.extend(refs.unlisted);
  violations.extend(refs.stale);
  violations.extend(refs.count);
  let normalized_keys = allowlist
    .into_iter()
    .filter(|(_, info)| info.category == "normalized-key")
    .map(|(path, info)| (path, info.old_path_lines))
    .collect();
  Ok(OldPathRefsReport { violations, normalized_keys })
}
