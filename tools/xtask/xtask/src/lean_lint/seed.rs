// SPDX-License-Identifier: Apache-2.0
//! One-time local Lean Layer 1 store seeder (`lean-seed-layer1`, #2129).
//!
//! Populates `$HOME/.cache/lean/layer1/<key>` (or `$FRAKTOR_LEAN_LAYER1_STORE/<key>`) in an
//! isolated staging directory and seals it with `lean_layer1::seal` so all worktrees share a
//! verified read-only Layer 1 store without duplicating Mathlib or Aeneas builds.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{self, Command},
};

use lean_layer1::{absolutize_path, probe_store, seal, set_tree_writable, symlink_dir, Decision};

use super::targets::Res;

pub(crate) struct SeedArgs {
  pub(crate) root:             PathBuf,
  pub(crate) store:            PathBuf,
  pub(crate) aeneas_dir:       Option<PathBuf>,
  pub(crate) toolchain_prefix: Option<PathBuf>,
  pub(crate) dry_run:          bool,
}

fn detect_toolchain_prefix(root: &Path, explicit: Option<&Path>) -> Res<PathBuf> {
  if let Some(dir) = explicit {
    return Ok(absolutize_path(dir)?);
  }
  let lean_dir = root.join("tools/lean");
  let output = Command::new("lean").arg("--print-prefix").current_dir(&lean_dir).output().map_err(|e| {
    format!(
      "failed to invoke `lean --print-prefix` in {}: {e}; install Lean matching tools/lean/lean-toolchain first",
      lean_dir.display()
    )
  })?;
  if !output.status.success() {
    return Err(format!("`lean --print-prefix` failed: {}", String::from_utf8_lossy(&output.stderr).trim()).into());
  }
  let prefix = String::from_utf8(output.stdout)?.trim().to_string();
  if prefix.is_empty() {
    return Err("`lean --print-prefix` returned an empty path".into());
  }
  Ok(absolutize_path(Path::new(&prefix))?)
}

fn detect_aeneas_dir(root: &Path, explicit: Option<&Path>) -> Res<Option<PathBuf>> {
  if let Some(dir) = explicit {
    return Ok(Some(absolutize_path(dir)?));
  }
  if let Some(env_dir) = env::var_os("AENEAS_DIR").filter(|v| !v.is_empty()) {
    return Ok(Some(absolutize_path(Path::new(&env_dir))?));
  }
  let local = root.join("tools/lean/.aeneas");
  Ok(local.is_dir().then_some(local))
}

/// Copies the directory `src`, or the one it links to. Links inside it stay links.
#[cfg(unix)]
fn copy_tree(src: &Path, dst: &Path) -> Res<()> {
  // `cp -P` would copy a linked `src` as a link, whose contents no digest covers (#2402).
  let src = fs::canonicalize(src).map_err(|e| format!("{}: {e}", src.display()))?;
  let status = Command::new("cp").args(["-R", "-P"]).arg(&src).arg(dst).status()?;
  if !status.success() {
    return Err(format!("failed to copy {} -> {}", src.display(), dst.display()).into());
  }
  // The source can be a sealed store, which is read-only.
  set_tree_writable(dst, true)?;
  Ok(())
}

#[cfg(not(unix))]
fn copy_tree(_src: &Path, _dst: &Path) -> Res<()> {
  Err("lean-seed-layer1 tree staging is only supported on Unix hosts".into())
}

pub(crate) fn run_seed(args: &SeedArgs) -> Res<()> {
  let store = absolutize_path(&args.store)?;
  let probe = probe_store(&args.root, &store);
  if probe.decision == Decision::Use {
    println!("lean-seed-layer1: already seeded and verified at {}", probe.dir.display());
    return Ok(());
  }
  let key = match probe.key {
    | Some(k) => k,
    | None => {
      return Err(
        format!("cannot derive Layer 1 key: {}", probe.key_error.as_deref().unwrap_or("unknown error")).into(),
      );
    },
  };
  let target_dir = store.join(&key);
  let toolchain_prefix = detect_toolchain_prefix(&args.root, args.toolchain_prefix.as_deref());
  let aeneas_dir = detect_aeneas_dir(&args.root, args.aeneas_dir.as_deref())?;

  if args.dry_run {
    println!("lean-seed-layer1 (dry-run):");
    println!("  store:            {}", store.display());
    println!("  key:              {key}");
    println!("  target:           {}", target_dir.display());
    println!("  current status:   {}", probe.decision.code());
    println!(
      "  toolchain prefix: {}",
      toolchain_prefix.as_ref().map_or_else(|e| format!("<missing: {e}>"), |p| p.display().to_string())
    );
    println!(
      "  aeneas dir:       {}",
      aeneas_dir
        .as_ref()
        .map_or_else(|| "<unset; pass --aeneas-dir or set AENEAS_DIR>".into(), |p| p.display().to_string())
    );
    println!(
      "  steps:            stage toolchain + aeneas + lake exe cache get + lake build Aeneas -> lean-layer1 seal"
    );
    return Ok(());
  }

  let toolchain_prefix = toolchain_prefix?;
  let aeneas_dir = aeneas_dir.ok_or(
    "Aeneas directory not found; pass --aeneas-dir <path>, set AENEAS_DIR, or populate tools/lean/.aeneas first",
  )?;
  if !aeneas_dir.join("backends/lean").is_dir() {
    return Err(format!("{} lacks backends/lean", aeneas_dir.display()).into());
  }
  if target_dir.exists() {
    return Err(
      format!(
        "{} already exists with status `{}`; remove it manually before reseeding (`chmod -R u+w` first, a sealed store is read-only)",
        target_dir.display(),
        probe.decision.code()
      )
      .into(),
    );
  }

  fs::create_dir_all(&store)?;
  let store = fs::canonicalize(&store).unwrap_or(store);
  let staging = store.join(format!(".staging-{key}-{}", process::id()));
  let workspace = store.join(format!(".workspace-{key}-{}", process::id()));
  if staging.exists() {
    fs::remove_dir_all(&staging)?;
  }
  if workspace.exists() {
    fs::remove_dir_all(&workspace)?;
  }

  let result = stage_and_seal(&args.root, &store, &staging, &workspace, &toolchain_prefix, &aeneas_dir);
  let _cleanup_ws = fs::remove_dir_all(&workspace);
  if result.is_err() && staging.exists() {
    let _cleanup_staging = fs::remove_dir_all(&staging);
  }
  let (sealed_key, digest) = result?;
  println!("lean-seed-layer1: sealed {sealed_key} ({digest}) at {}", store.join(&sealed_key).display());
  Ok(())
}

fn stage_and_seal(
  root: &Path,
  store: &Path,
  staging: &Path,
  workspace: &Path,
  toolchain_prefix: &Path,
  aeneas_dir: &Path,
) -> Res<(String, String)> {
  fs::create_dir_all(staging)?;
  fs::create_dir_all(workspace)?;
  copy_tree(toolchain_prefix, &staging.join("toolchain"))?;
  copy_tree(aeneas_dir, &staging.join("aeneas"))?;

  let lean_src = root.join("tools/lean");
  for file in ["lean-toolchain", "lake-manifest.json", "lakefile.lean"] {
    fs::copy(lean_src.join(file), workspace.join(file))?;
  }
  fs::create_dir_all(workspace.join("targets"))?;
  symlink_dir(&staging.join("aeneas"), &workspace.join(".aeneas"))?;

  let lake = staging.join("toolchain/bin").join(if cfg!(windows) { "lake.exe" } else { "lake" });
  let lake_cmd = if lake.is_file() { lake } else { PathBuf::from("lake") };

  let run_lake = |lake_args: &[&str]| -> Res<()> {
    let status = Command::new(&lake_cmd).args(lake_args).current_dir(workspace).env_remove("CI").status()?;
    if !status.success() {
      return Err(format!("`lake {}` failed with status {:?}", lake_args.join(" "), status.code()).into());
    }
    Ok(())
  };

  run_lake(&["exe", "cache", "get"])?;
  run_lake(&["build", "Aeneas"])?;

  let built_packages = workspace.join(".lake/packages");
  if !built_packages.is_dir() {
    return Err(format!("expected {} after `lake exe cache get`", built_packages.display()).into());
  }
  copy_tree(&built_packages, &staging.join("packages"))?;

  seal(root, store, staging)
}
