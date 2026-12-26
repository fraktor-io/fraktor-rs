// SPDX-License-Identifier: Apache-2.0
//! Thin I/O and git adapter enforcing owning-crate `specs/{interface,boundary,impl}/` directory
//! layout and filename conventions for crate Quint specs, delegating every pure layout,
//! owning-crate, and ratchet decision to `spec_kind_domain::layout` (#2782, #2846).

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::Path,
};

use spec_kind_domain::{
  layout::{
    check_layout, is_epoch_upgrade, judge_lock_file, judge_row_addition, judge_spec_ratchet, should_evaluate_layout,
    warns_empty_lock, CrateRole, LockFileVerdict, OwningCrateVerdict, ReplayTarget, RowAdditionVerdict,
    SpecRatchetVerdict, SpecSubdir, SpecSuffix,
  },
  Declared, Kind,
};

use super::{
  layout_diff::{BaseBlobs, LayoutTouchChecker},
  layout_io::{
    add_group_bundle_stem, bundle_impl_stems, parse_lock, parse_lock_epoch, spec_matches_bundle_src, LOCK_EPOCH_PREFIX,
  },
};
use crate::{mbt_replay_policy::git_diff::resolve_base, workspace_crates::WorkspaceCrate};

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

pub fn classify_subdir(subdir: Option<&str>) -> SpecSubdir {
  match subdir {
    | Some("interface") => SpecSubdir::Interface,
    | Some("boundary") => SpecSubdir::Boundary,
    | Some("impl") => SpecSubdir::Impl,
    | _ => SpecSubdir::Other,
  }
}

/// `_rules.qnt` is the name of a `boundary` spec that has rules alone (#3000).
pub fn classify_suffix(file_name: &str) -> SpecSuffix {
  if file_name.ends_with("_contract.qnt") {
    SpecSuffix::Contract
  } else if file_name.ends_with("_boundary.qnt") || file_name.ends_with("_rules.qnt") {
    SpecSuffix::Boundary
  } else if file_name.ends_with("_impl.qnt") {
    SpecSuffix::Impl
  } else {
    SpecSuffix::Other
  }
}

fn classify_crate_role(crate_dir: &str) -> CrateRole {
  if crate_dir.ends_with("/bundle") {
    CrateRole::Bundle
  } else if crate_dir.ends_with("/kernel") {
    CrateRole::Kernel
  } else {
    CrateRole::Other
  }
}

fn classify_replay_target<'a>(
  crate_dir: &str,
  replay_target_crates: &'a BTreeSet<String>,
  dir_by_name: &BTreeMap<&str, &'a str>,
) -> (ReplayTarget, Option<(&'a str, Option<&'a str>)>) {
  if replay_target_crates.len() != 1 {
    return (ReplayTarget::NoneOrMultiple, None);
  }
  let Some(target_crate) = replay_target_crates.iter().next() else {
    return (ReplayTarget::NoneOrMultiple, None);
  };
  let target_dir = dir_by_name.get(target_crate.as_str()).copied();
  let kind = match target_dir {
    | Some(dir) if dir == crate_dir => ReplayTarget::SameCrate,
    | Some(dir) if crate_dir.strip_suffix("/kernel").is_some_and(|group| dir == format!("{group}/bundle")) => {
      ReplayTarget::SiblingBundle
    },
    | Some(_) => ReplayTarget::OtherProductCrate,
    | None => ReplayTarget::UnknownCrate,
  };
  (kind, Some((target_crate.as_str(), target_dir)))
}

/// Checks owning-crate placement, subdirectory match, and filename convention for one crate spec.
pub fn check_spec_layout(
  path: &str,
  declared: Declared,
  replay_target_crates: &BTreeSet<String>,
  product_crates: &[WorkspaceCrate],
  bundle_stems: &BTreeSet<String>,
) -> Vec<LayoutFinding> {
  if !path.starts_with("crates/") {
    return vec![];
  }
  let Declared::Kind(kind) = declared else {
    return vec![];
  };
  let Some((crate_dir, rel)) = path.rsplit_once("/specs/") else {
    return vec![];
  };

  let (subdir, file_name) = match rel.rsplit_once('/') {
    | Some((dir, name)) => (Some(dir), name),
    | None => (None, rel),
  };
  let crate_role = classify_crate_role(crate_dir);
  let crate_dirs: BTreeSet<&str> = product_crates.iter().map(|c| c.rel_dir.as_str()).collect();
  let dir_by_name: BTreeMap<&str, &str> =
    product_crates.iter().map(|c| (c.name.as_str(), c.rel_dir.as_str())).collect();
  let sibling_kernel_dir = crate_dir.strip_suffix("/bundle").map(|group| format!("{group}/kernel"));
  let has_sibling_kernel = sibling_kernel_dir.as_deref().is_some_and(|dir| crate_dirs.contains(dir));
  let matches_bundle_src = crate_role == CrateRole::Bundle && spec_matches_bundle_src(file_name, bundle_stems);
  let (replay_target, single_target) = classify_replay_target(crate_dir, replay_target_crates, &dir_by_name);

  let check = check_layout(
    kind,
    classify_subdir(subdir),
    classify_suffix(file_name),
    crate_role,
    has_sibling_kernel,
    matches_bundle_src,
    replay_target,
  );

  let want_dir = expected_subdir(kind);
  let want_suffix = expected_suffix(kind);
  let mut out = Vec::new();
  if !check.subdir_ok {
    let found_dir = subdir.unwrap_or("(flat)");
    out.push(LayoutFinding {
      code:   "SPEC_LAYOUT_SUBDIR",
      detail: format!("`// spec-kind: {want_dir}` spec is under `specs/{found_dir}`, expected `specs/{want_dir}/`"),
      fix:    format!("move the spec to `{crate_dir}/specs/{want_dir}/`"),
    });
  }
  if !check.suffix_ok {
    out.push(LayoutFinding {
      code:   "SPEC_LAYOUT_FILENAME",
      detail: format!("`// spec-kind: {want_dir}` filename `{file_name}` must end with `{want_suffix}`"),
      fix:    format!("rename `{file_name}` to end with `{want_suffix}`"),
    });
  }
  match check.owning_crate {
    | OwningCrateVerdict::Allowed => {},
    | OwningCrateVerdict::BundleReplayTargetsOther => {
      if let Some((target_crate, target_dir)) = single_target {
        let target_hint = match target_dir {
          | Some(dir) => format!("owning crate `{dir}/specs/{want_dir}/`"),
          | None => format!("the owning crate for `{target_crate}`"),
        };
        out.push(LayoutFinding {
          code:   "SPEC_OWNING_CRATE",
          detail: format!(
            "`{want_dir}` spec lives in bundle crate `{crate_dir}` but its positive replay targets `{target_crate}`"
          ),
          fix:    format!("move the spec to {target_hint}"),
        });
      }
    },
    | OwningCrateVerdict::BundleMissingSrcModule => {
      let kernel_dir = sibling_kernel_dir.as_deref().unwrap_or(crate_dir);
      out.push(LayoutFinding {
        code:   "SPEC_OWNING_CRATE",
        detail: format!(
          "`{want_dir}` spec lives in bundle crate `{crate_dir}` with no matching implementation module under \
           `{crate_dir}/src/`"
        ),
        fix:    format!(
          "move the spec to its owning crate (e.g. `{kernel_dir}/specs/{want_dir}/`, or the owning \
           adaptor/typed/domain crate)"
        ),
      });
    },
    | OwningCrateVerdict::ReplayTargetsOtherCrate => {
      if let Some((target_crate, Some(target_dir))) = single_target {
        out.push(LayoutFinding {
          code:   "SPEC_OWNING_CRATE",
          detail: format!(
            "`{want_dir}` spec lives in `{crate_dir}` but its positive replay targets `{target_crate}` (`{target_dir}`)"
          ),
          fix:    format!("move the spec to owning crate `{target_dir}/specs/{want_dir}/`"),
        });
      }
    },
  }
  out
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
  let base_rev = resolve_base(root, None, false).map_err(|err| format!("[SPEC_KIND_INPUT] base commit: {err}"))?;
  let mut base_blobs = match base_rev.as_deref() {
    | Some(rev) => Some(BaseBlobs::new(root, rev).map_err(|err| format!("[SPEC_KIND_INPUT] base tree: {err}"))?),
    | None => None,
  };
  let base_lock_text = match base_blobs.as_mut() {
    | Some(blobs) => blobs.read_blob(LOCK_PATH).map_err(|err| format!("[SPEC_KIND_INPUT] {LOCK_PATH}: {err}"))?,
    | None => None,
  };
  let base_lock = base_lock_text.as_deref().map(|text| parse_lock(text, LOCK_PATH).0);
  let base_epoch = base_lock_text.as_deref().map(parse_lock_epoch).unwrap_or(0);

  if !should_evaluate_layout(force_check, has_lock, base_lock.is_some()) {
    return Ok(vec![]);
  }

  let mut errors = Vec::new();
  let (here_lock, here_epoch) = if has_lock {
    let text = fs::read_to_string(&lock_file).map_err(|err| format!("[SPEC_KIND_INPUT] {LOCK_PATH}: {err}"))?;
    let (rows, lock_errors) = parse_lock(&text, LOCK_PATH);
    errors.extend(lock_errors);
    (rows, parse_lock_epoch(&text))
  } else {
    (BTreeSet::new(), 0)
  };

  let in_ci = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
  let emit_summary_warning = |code: &str, msg: &str| {
    eprintln!("warning[{code}]: {msg}");
    if in_ci {
      println!("::warning title=spec-layout::{msg}");
    }
  };

  if warns_empty_lock(has_lock, here_lock.is_empty()) {
    emit_summary_warning(
      "empty-spec-layout-lock",
      &format!("{LOCK_PATH} has 0 entries left; delete it and remove the layout ratchet from `xtask spec-kind`"),
    );
  }

  match judge_lock_file(has_lock, base_lock.is_some(), base_epoch, here_epoch) {
    | LockFileVerdict::Ok => {},
    | LockFileVerdict::LockGone => errors.push(format!(
      "[LAYOUT_LOCK_GONE] {LOCK_PATH}: base has the layout ratchet lockfile and this tree deleted it\n  fix: restore \
       {LOCK_PATH} (empty when no row remains) or remove the ratchet rules once burned down to 0"
    )),
    | LockFileVerdict::EpochDowngrade => errors.push(format!(
      "[LAYOUT_EPOCH_DOWNGRADE] {LOCK_PATH}: lock epoch downgraded from {base_epoch} to {here_epoch}\n  fix: keep \
       `{LOCK_EPOCH_PREFIX} {base_epoch}` in {LOCK_PATH}"
    )),
  }

  let epoch_upgrade = is_epoch_upgrade(base_epoch, here_epoch);
  let mut base_bundle_stems_cache: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  if let Some(ref base_rows) = base_lock {
    for row in &here_lock {
      let in_base_lock = base_rows.contains(row);
      let (existed_in_base, matched_in_base) = if !in_base_lock && epoch_upgrade {
        if let Some(ref blobs) = base_blobs {
          let existed = blobs.has_path(row);
          let matched = row.rsplit_once("/specs/").filter(|(crate_dir, _)| crate_dir.ends_with("/bundle")).is_some_and(
            |(crate_dir, rel)| {
              let file_name = rel.rsplit('/').next().unwrap_or(rel);
              let stems = base_bundle_stems_cache.entry(crate_dir.to_owned()).or_insert_with(|| {
                let mut stems = blobs.bundle_impl_stems(crate_dir);
                add_group_bundle_stem(crate_dir, &mut stems);
                stems
              });
              spec_matches_bundle_src(file_name, stems)
            },
          );
          (existed, matched)
        } else {
          (false, false)
        }
      } else {
        (false, false)
      };
      if judge_row_addition(true, in_base_lock, true, epoch_upgrade, existed_in_base, matched_in_base)
        == RowAdditionVerdict::RowAdded
      {
        errors.push(format!(
          "[LAYOUT_ROW_ADDED] {row}: cannot add new rows to {LOCK_PATH}\n  fix: move/rename the spec to conform to \
           owning-crate `specs/{{interface,boundary,impl}}/` layout instead of grandfathering it"
        ));
      }
    }
  }

  let bundle_stems_by_dir: BTreeMap<&str, BTreeSet<String>> = product_crates
    .iter()
    .filter(|c| c.rel_dir.ends_with("/bundle"))
    .map(|c| (c.rel_dir.as_str(), bundle_impl_stems(root, &c.rel_dir)))
    .collect();
  let empty_stems = BTreeSet::new();
  let empty_targets = BTreeSet::new();
  let mut findings_by_spec: BTreeMap<&str, Vec<LayoutFinding>> = BTreeMap::new();
  for (path, declared) in specs {
    if !path.starts_with("crates/") {
      continue;
    }
    let targets = replay_targets.get(path).unwrap_or(&empty_targets);
    let stems =
      path.rsplit_once("/specs/").and_then(|(crate_dir, _)| bundle_stems_by_dir.get(crate_dir)).unwrap_or(&empty_stems);
    let found = check_spec_layout(path, *declared, targets, product_crates, stems);
    if !found.is_empty() {
      findings_by_spec.insert(path.as_str(), found);
    }
  }

  let mut touch_checker = LayoutTouchChecker::default();
  let mut grandfathered_count = 0usize;
  let all_paths: BTreeSet<&str> =
    here_lock.iter().map(String::as_str).chain(findings_by_spec.keys().copied()).collect();
  for path in all_paths {
    let found = findings_by_spec.get(path);
    let has_violation = found.is_some();
    let in_here_lock = here_lock.contains(path);
    let modified = if has_violation && in_here_lock {
      match base_blobs.as_mut() {
        | Some(blobs) => touch_checker.is_modified(root, blobs, path)?,
        | None => false,
      }
    } else {
      false
    };
    match judge_spec_ratchet(has_violation, in_here_lock, modified) {
      | SpecRatchetVerdict::Clear => {},
      | SpecRatchetVerdict::RowUnused => errors.push(format!(
        "[LAYOUT_ROW_UNUSED] {path}: listed in {LOCK_PATH} but now conforms or no longer exists\n  fix: remove \
         `{path}` from {LOCK_PATH}"
      )),
      | SpecRatchetVerdict::UnlistedViolation => {
        if let Some(findings) = found {
          for finding in findings {
            errors.push(format!("[{}] {path}: {}\n  fix: {}", finding.code, finding.detail, finding.fix));
          }
        }
      },
      | SpecRatchetVerdict::Touched => {
        if let Some(findings) = found {
          let codes: Vec<&str> = findings.iter().map(|f| f.code).collect();
          errors.push(format!(
            "[SPEC_LAYOUT_TOUCHED] {path}: modified grandfathered spec must conform ({})\n  fix: {}",
            codes.join(", "),
            findings[0].fix
          ));
        }
      },
      | SpecRatchetVerdict::Grandfathered => {
        if let Some(findings) = found {
          let codes: Vec<&str> = findings.iter().map(|f| f.code).collect();
          grandfathered_count += 1;
          eprintln!("warning[spec-layout]: {path}: {}", codes.join(", "));
        }
      },
    }
  }

  if grandfathered_count > 0 {
    emit_summary_warning(
      "spec-layout",
      &format!("grandfathered non-conforming specs: {grandfathered_count}, see {LOCK_PATH}"),
    );
  }

  Ok(errors)
}
