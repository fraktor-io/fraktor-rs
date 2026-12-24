// SPDX-License-Identifier: Apache-2.0
//! Enforces owning-crate `specs/{interface,boundary,impl}/` directory layout and filename
//! conventions for crate Quint specs, with a strictly non-increasing warning ratchet in
//! `docs/verification/spec-layout.lock` (#2782).

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::Path,
};

use spec_kind_domain::{Declared, Kind};

use super::text::without_comments;
use crate::{
  mbt_replay_policy::git_diff::{git_show, resolve_base},
  workspace_crates::WorkspaceCrate,
};

pub const LOCK_PATH: &str = "docs/verification/spec-layout.lock";

/// A layout violation on one crate spec.
pub struct LayoutFinding {
  pub code:   &'static str,
  pub detail: String,
  pub fix:    String,
}

/// Expected subdirectory name for a declared kind.
pub fn expected_subdir(kind: Kind) -> &'static str {
  match kind {
    | Kind::Interface => "interface",
    | Kind::Boundary => "boundary",
    | Kind::Impl => "impl",
  }
}

/// Expected filename suffix (including `.qnt`) for a declared kind.
pub fn expected_suffix(kind: Kind) -> &'static str {
  match kind {
    | Kind::Interface => "_contract.qnt",
    | Kind::Boundary => "_boundary.qnt",
    | Kind::Impl => "_impl.qnt",
  }
}

/// Checks owning-crate placement, subdirectory match, and filename convention for one crate spec.
pub fn check_spec_layout(
  path: &str,
  declared: Declared,
  replay_target_crates: &BTreeSet<String>,
  product_crates: &[WorkspaceCrate],
) -> Vec<LayoutFinding> {
  if !path.starts_with("crates/") {
    return vec![];
  }
  let Declared::Kind(kind) = declared else {
    return vec![];
  };

  let mut out = Vec::new();
  let Some((crate_dir, rel)) = path.rsplit_once("/specs/") else {
    return out;
  };

  // 1. Subdirectory under `specs/` must match `// spec-kind:`.
  let want_dir = expected_subdir(kind);
  let (subdir, file_name) = match rel.split_once('/') {
    | Some((dir, name)) if !name.contains('/') => (Some(dir), name),
    | Some(_) => (None, rel.rsplit('/').next().unwrap_or(rel)),
    | None => (None, rel),
  };
  if subdir != Some(want_dir) {
    let found_dir = subdir.unwrap_or("(flat)");
    out.push(LayoutFinding {
      code:   "SPEC_LAYOUT_SUBDIR",
      detail: format!("`// spec-kind: {want_dir}` spec is under `specs/{found_dir}`, expected `specs/{want_dir}/`"),
      fix:    format!("move the spec to `{crate_dir}/specs/{want_dir}/`"),
    });
  }

  // 2. Filename suffix must match `// spec-kind:`.
  let want_suffix = expected_suffix(kind);
  if !file_name.ends_with(want_suffix) {
    out.push(LayoutFinding {
      code:   "SPEC_LAYOUT_FILENAME",
      detail: format!("`// spec-kind: {want_dir}` filename `{file_name}` must end with `{want_suffix}`"),
      fix:    format!("rename `{file_name}` to end with `{want_suffix}`"),
    });
  }

  // 3. Owning-crate placement.
  let crate_dirs: BTreeSet<&str> = product_crates.iter().map(|c| c.rel_dir.as_str()).collect();
  let dir_by_name: BTreeMap<&str, &str> =
    product_crates.iter().map(|c| (c.name.as_str(), c.rel_dir.as_str())).collect();

  if kind == Kind::Impl {
    if let Some(group_dir) = crate_dir.strip_suffix("/bundle") {
      let kernel_dir = format!("{group_dir}/kernel");
      if crate_dirs.contains(kernel_dir.as_str()) {
        out.push(LayoutFinding {
          code:   "SPEC_OWNING_CRATE",
          detail: format!("`impl` spec lives in bundle crate `{crate_dir}` while `{kernel_dir}` exists"),
          fix:    format!("move the spec to owning crate `{kernel_dir}/specs/impl/`"),
        });
      }
    }
  }

  if matches!(kind, Kind::Impl | Kind::Boundary) && replay_target_crates.len() == 1 {
    if let Some(target_crate) = replay_target_crates.iter().next() {
      if let Some(&target_dir) = dir_by_name.get(target_crate.as_str()) {
        // An `impl` spec owned by `crates/<group>/kernel` may be driven by an integration replay
        // whose `target_crate` is the sibling `crates/<group>/bundle` crate (e.g. when the test
        // also uses bundle wiring). Do not contradict Rule 3a with a Catch-22.
        let sibling_bundle_for_kernel = kind == Kind::Impl
          && crate_dir.strip_suffix("/kernel").is_some_and(|group| target_dir == format!("{group}/bundle"));
        if target_dir != crate_dir && !sibling_bundle_for_kernel {
          let already_flagged = out.iter().any(|f| f.code == "SPEC_OWNING_CRATE");
          if !already_flagged {
            out.push(LayoutFinding {
              code:   "SPEC_OWNING_CRATE",
              detail: format!(
                "`{want_dir}` spec lives in `{crate_dir}` but its positive replay targets `{target_crate}` (`{target_dir}`)"
              ),
              fix:    format!("move the spec to owning crate `{target_dir}/specs/{want_dir}/`"),
            });
          }
        }
      }
    }
  }

  out
}

fn parse_lock(text: &str) -> BTreeSet<String> {
  text.lines().map(str::trim).filter(|line| !line.is_empty() && !line.starts_with('#')).map(str::to_owned).collect()
}

/// Normalizes only the quoted path literal in `from "..."` / `from '...'` on `import`/`export`
/// lines while preserving module names, aliases, and parameters so semantic import edits still
/// trigger `SPEC_LAYOUT_TOUCHED`.
fn normalize_import_path(line: &str) -> String {
  if !(line.starts_with("import ") || line.starts_with("export ")) {
    return line.to_owned();
  }
  let Some(from_idx) = line.rfind(" from ") else {
    return line.to_owned();
  };
  let after_from = &line[from_idx + " from ".len()..];
  let trimmed_after = after_from.trim_start();
  let Some(quote) = trimmed_after.chars().next().filter(|&c| c == '"' || c == '\'') else {
    return line.to_owned();
  };
  let rest = &trimmed_after[1..];
  let Some(end_quote) = rest.find(quote) else {
    return line.to_owned();
  };
  let suffix = &rest[end_quote + 1..];
  format!("{} from \"<path>\"{suffix}", &line[..from_idx])
}

/// Canonicalizes a `.qnt` file for `SPEC_LAYOUT_TOUCHED` comparison: ignores comments, blank lines,
/// and `import`/`export ... from "<path>"` path strings, while preserving every other token
/// including imported module names, aliases, and parameters.
fn normalized_for_layout_touch(text: &str) -> String {
  without_comments(text)
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .map(normalize_import_path)
    .collect::<Vec<_>>()
    .join("\n")
}

/// Evaluates layout rules across all specs, enforcing the ratchet lockfile when present or when
/// `force_check` is true.
pub fn evaluate_layout(
  root: &Path,
  force_check: bool,
  specs: &BTreeMap<String, Declared>,
  replay_targets: &BTreeMap<String, BTreeSet<String>>,
  product_crates: &[WorkspaceCrate],
) -> Result<Vec<String>, String> {
  let lock_file = root.join(LOCK_PATH);
  let has_lock = lock_file.is_file();
  let base_rev = resolve_base(root, None, false).unwrap_or(None);
  let base_lock =
    base_rev.as_deref().and_then(|rev| git_show(root, rev, LOCK_PATH).ok().flatten()).map(|t| parse_lock(&t));

  if !force_check && !has_lock && base_lock.is_none() {
    return Ok(vec![]);
  }

  let mut errors = Vec::new();
  if base_lock.is_some() && !has_lock {
    errors.push(format!(
      "[LAYOUT_LOCK_GONE] {LOCK_PATH}: base has the layout ratchet lockfile and this tree deleted it\n  fix: restore \
       {LOCK_PATH} (empty when no row remains) or remove the ratchet rules once burned down to 0"
    ));
  }

  let here_lock = if has_lock {
    let text = fs::read_to_string(&lock_file).map_err(|err| format!("[SPEC_KIND_INPUT] {LOCK_PATH}: {err}"))?;
    parse_lock(&text)
  } else {
    BTreeSet::new()
  };

  let in_ci = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
  let emit_warning = |code: &str, msg: &str| {
    eprintln!("warning[{code}]: {msg}");
    if in_ci {
      println!("::warning title=spec-layout::{msg}");
    }
  };

  if has_lock && here_lock.is_empty() {
    emit_warning(
      "empty-spec-layout-lock",
      &format!("{LOCK_PATH} has 0 entries left; delete it and remove the layout ratchet from `xtask spec-kind`"),
    );
  }

  if let Some(ref base_rows) = base_lock {
    for row in here_lock.difference(base_rows) {
      errors.push(format!(
        "[LAYOUT_ROW_ADDED] {row}: cannot add new rows to {LOCK_PATH}\n  fix: move/rename the spec to conform to \
         owning-crate `specs/{{interface,boundary,impl}}/` layout instead of grandfathering it"
      ));
    }
  }

  let empty_targets = BTreeSet::new();
  let mut findings_by_spec: BTreeMap<&str, Vec<LayoutFinding>> = BTreeMap::new();
  for (path, declared) in specs {
    if !path.starts_with("crates/") {
      continue;
    }
    let targets = replay_targets.get(path).unwrap_or(&empty_targets);
    let found = check_spec_layout(path, *declared, targets, product_crates);
    if !found.is_empty() {
      findings_by_spec.insert(path.as_str(), found);
    }
  }

  for row in &here_lock {
    if !findings_by_spec.contains_key(row.as_str()) {
      errors.push(format!(
        "[LAYOUT_ROW_UNUSED] {row}: listed in {LOCK_PATH} but now conforms or no longer exists\n  fix: remove `{row}` \
         from {LOCK_PATH}"
      ));
    }
  }

  let mut grandfathered_count = 0usize;
  for (path, found) in &findings_by_spec {
    let codes: Vec<&str> = found.iter().map(|f| f.code).collect();
    if here_lock.contains(*path) {
      let modified = match base_rev.as_deref() {
        | Some(rev) => {
          let base_blob = git_show(root, rev, path).ok().flatten();
          let current = fs::read_to_string(root.join(path)).ok();
          match (base_blob, current) {
            | (Some(before), Some(now)) => normalized_for_layout_touch(&before) != normalized_for_layout_touch(&now),
            | _ => false,
          }
        },
        | None => false,
      };
      if modified {
        errors.push(format!(
          "[SPEC_LAYOUT_TOUCHED] {path}: modified grandfathered spec must conform ({})\n  fix: {}",
          codes.join(", "),
          found[0].fix
        ));
      } else {
        grandfathered_count += 1;
        emit_warning("spec-layout", &format!("{path}: {}", codes.join(", ")));
      }
    } else {
      for finding in found {
        errors.push(format!("[{}] {path}: {}\n  fix: {}", finding.code, finding.detail, finding.fix));
      }
    }
  }

  if grandfathered_count > 0 {
    emit_warning("spec-layout", &format!("grandfathered non-conforming specs: {grandfathered_count}, see {LOCK_PATH}"));
  }

  Ok(errors)
}
