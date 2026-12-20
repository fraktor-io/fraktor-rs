//! The lib and bin targets of a workspace, as `cargo metadata` lists them.
//!
//! Cargo decides which files are crate roots: explicit paths, auto-discovery,
//! `autolib` and `autobins`, a bin that shadows a discovered one of the same
//! name, files it skips. The checker asks Cargo instead of guessing.

use std::{
  collections::HashMap,
  env,
  ffi::OsString,
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::Value;

/// The target kinds of a library, and of a binary.
const ROOT_KINDS: [&str; 7] = ["lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro", "bin"];

/// Target kinds that Cargo compiles in a non-test build (lib, bin, and build script).
const BUILD_ROOT_KINDS: [&str; 8] =
  ["lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro", "bin", "custom-build"];

/// The nearest directory above `file` that holds a `Cargo.toml`.
pub(crate) fn crate_dir(file: &Path) -> Option<PathBuf> {
  file.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file()).map(Path::to_path_buf)
}

/// The source files of the lib and bin targets of one workspace.
pub(crate) struct CargoTargets {
  /// The canonical source files of the targets.
  roots: Vec<PathBuf>,
  /// The canonical directories of the packages of the workspace.
  pub(crate) package_dirs: Vec<PathBuf>,
  /// Per-package canonical build roots (lib, bin, and custom-build).
  package_roots: HashMap<PathBuf, Vec<PathBuf>>,
}

impl CargoTargets {
  /// Runs `cargo metadata --format-version 1 --no-deps` on the manifest in
  /// `crate_dir`. The error says why the list could not be read.
  pub(crate) fn read(crate_dir: &Path) -> Result<Self, String> {
    let cargo = env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
    let output = Command::new(cargo)
      .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path"])
      .arg(crate_dir.join("Cargo.toml"))
      .output()
      .map_err(|error| format!("cargo を起動できません: {error}"))?;
    if !output.status.success() {
      return Err(format!("`cargo metadata` が失敗しました: {}", String::from_utf8_lossy(&output.stderr).trim()));
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
      .map_err(|error| format!("`cargo metadata` の出力を読めません: {error}"))?;
    let packages = metadata["packages"].as_array().ok_or("`cargo metadata` の出力に packages がありません")?;
    let mut targets = Self { roots: Vec::new(), package_dirs: Vec::new(), package_roots: HashMap::new() };
    for package in packages {
      let manifest = package["manifest_path"].as_str().ok_or("`cargo metadata` の出力に manifest_path がありません")?;
      let pkg_dir = Path::new(manifest).parent().map(canonical);
      if let Some(dir) = &pkg_dir {
        targets.package_dirs.push(dir.clone());
      }
      for target in package["targets"].as_array().ok_or("`cargo metadata` の出力に targets がありません")? {
        let is_root = has_kind(target, &ROOT_KINDS);
        let is_build = has_kind(target, &BUILD_ROOT_KINDS);
        if is_root || is_build {
          let path = target["src_path"].as_str().ok_or("`cargo metadata` の出力に src_path がありません")?;
          let canon = canonical(Path::new(path));
          if is_root {
            targets.roots.push(canon.clone());
          }
          if is_build && let Some(dir) = &pkg_dir {
            targets.package_roots.entry(dir.clone()).or_default().push(canon);
          }
        }
      }
    }
    Ok(targets)
  }

  /// Whether `file` is the source file of a lib or bin target.
  pub(crate) fn has_root(&self, file: &Path) -> bool {
    fs::canonicalize(file).is_ok_and(|file| self.roots.contains(&file))
  }

  /// Canonical lib, bin, and build-script roots of the package in `crate_dir`.
  pub(crate) fn crate_roots(&self, crate_dir: &Path) -> Vec<PathBuf> {
    let key = canonical(crate_dir);
    self.package_roots.get(&key).cloned().unwrap_or_default()
  }
}

fn has_kind(target: &Value, allowed: &[&str]) -> bool {
  target["kind"]
    .as_array()
    .is_some_and(|kinds| kinds.iter().any(|kind| kind.as_str().is_some_and(|kind| allowed.contains(&kind))))
}

fn canonical(path: &Path) -> PathBuf {
  fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}
