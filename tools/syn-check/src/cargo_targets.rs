//! The lib and bin targets and package layout of a workspace, as `cargo metadata` lists them.
//!
//! Cargo decides which files are crate roots and which directories are workspace packages:
//! explicit paths, auto-discovery, `autolib` and `autobins`, a bin that shadows a discovered
//! one of the same name, files it skips. The checker asks Cargo instead of guessing.

use std::{
  collections::{BTreeSet, HashMap},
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

/// One workspace member package reported by `cargo metadata --no-deps`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PackageInfo {
  /// The Cargo package name (`[package].name`).
  pub(crate) name: String,
  /// The canonical directory containing the package's `Cargo.toml`.
  pub(crate) dir: PathBuf,
}

/// The source files of the lib and bin targets and workspace packages of one workspace.
pub(crate) struct CargoTargets {
  /// The canonical workspace root directory.
  pub(crate) workspace_root: PathBuf,
  /// The canonical source files of the targets.
  roots: Vec<PathBuf>,
  /// Workspace member packages, sorted by canonical `dir` then `name`.
  packages: Vec<PackageInfo>,
  /// The canonical directories of the packages of the workspace.
  pub(crate) package_dirs: Vec<PathBuf>,
  /// Per-package canonical build roots (lib, bin, and custom-build).
  package_roots: HashMap<PathBuf, Vec<PathBuf>>,
}

impl CargoTargets {
  /// Runs `cargo metadata --format-version 1 --no-deps` on the manifest in
  /// `crate_dir`. The error says why the list could not be read.
  pub(crate) fn read(crate_dir: &Path) -> Result<Self, String> {
    let manifest_path = crate_dir.join("Cargo.toml");
    if !manifest_path.is_file() {
      return Err(format!("Cargo.toml が見つかりません: {}", manifest_path.display()));
    }
    let cargo = env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
    let output = Command::new(cargo)
      .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path"])
      .arg(&manifest_path)
      .output()
      .map_err(|error| format!("cargo を起動できません: {error}"))?;
    if !output.status.success() {
      return Err(format!("`cargo metadata` が失敗しました: {}", String::from_utf8_lossy(&output.stderr).trim()));
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
      .map_err(|error| format!("`cargo metadata` の出力を読めません: {error}"))?;
    let ws_root_raw =
      metadata["workspace_root"].as_str().ok_or("`cargo metadata` の出力に workspace_root がありません")?;
    let workspace_root = canonical(Path::new(ws_root_raw));
    let member_ids: Option<BTreeSet<&str>> =
      metadata["workspace_members"].as_array().map(|arr| arr.iter().filter_map(Value::as_str).collect());
    let packages = metadata["packages"].as_array().ok_or("`cargo metadata` の出力に packages がありません")?;
    let mut targets = Self {
      workspace_root,
      roots: Vec::new(),
      packages: Vec::new(),
      package_dirs: Vec::new(),
      package_roots: HashMap::new(),
    };
    for package in packages {
      if let Some(members) = &member_ids
        && let Some(id) = package["id"].as_str()
        && !members.contains(id)
      {
        continue;
      }
      let name = package["name"].as_str().ok_or("`cargo metadata` の出力に name がありません")?.to_string();
      let manifest = package["manifest_path"].as_str().ok_or("`cargo metadata` の出力に manifest_path がありません")?;
      let pkg_dir = Path::new(manifest).parent().map(canonical);
      if let Some(dir) = &pkg_dir {
        targets.package_dirs.push(dir.clone());
        targets.packages.push(PackageInfo { name, dir: dir.clone() });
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
    targets.packages.sort_by(|a, b| a.dir.cmp(&b.dir).then_with(|| a.name.cmp(&b.name)));
    targets.package_dirs.sort();
    targets.package_dirs.dedup();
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

  /// Package name of the workspace member located at `crate_dir`.
  pub(crate) fn package_name(&self, crate_dir: &Path) -> Option<&str> {
    let key = canonical(crate_dir);
    self.packages.iter().find(|pkg| pkg.dir == key).map(|pkg| pkg.name.as_str())
  }

  /// Deepest workspace package whose directory contains `path`.
  pub(crate) fn package_for_path(&self, path: &Path) -> Option<&PackageInfo> {
    let key = canonical(path);
    self.packages.iter().filter(|pkg| key.starts_with(&pkg.dir)).max_by_key(|pkg| pkg.dir.components().count())
  }

  /// Canonical `<workspace_root>/crates` directory (resolving symlinks so it
  /// compares consistently against canonical `PackageInfo::dir` values).
  pub(crate) fn crates_dir(&self) -> PathBuf {
    canonical(&self.workspace_root.join("crates"))
  }

  /// Whether canonical `pkg_dir` is a product crate strictly under
  /// `<workspace_root>/crates/`.
  pub(crate) fn is_product_crate_dir(&self, pkg_dir: &Path) -> bool {
    let crates_dir = self.crates_dir();
    pkg_dir.starts_with(&crates_dir) && pkg_dir != crates_dir
  }

  /// All workspace member packages strictly under `<workspace_root>/crates/`,
  /// failing if zero product crates exist or any `Cargo.toml` under `crates/`
  /// is not registered as a workspace member.
  pub(crate) fn product_packages(&self) -> Result<Vec<&PackageInfo>, String> {
    let crates_dir = self.crates_dir();
    let mut products = Vec::new();
    for pkg in &self.packages {
      if pkg.dir == crates_dir {
        return Err("workspace crate cannot live directly at crates/Cargo.toml".to_string());
      }
      if self.is_product_crate_dir(&pkg.dir) {
        products.push(pkg);
      }
    }
    verify_no_unregistered_manifests(&crates_dir, &products)?;
    if products.is_empty() {
      return Err("no workspace crates found under crates/".to_string());
    }
    Ok(products)
  }

  /// Scan roots for `--workspace`: every product crate under `crates/`, plus `examples` when present.
  pub(crate) fn workspace_scan_roots(&self, base_dir: &Path) -> Result<Vec<PathBuf>, String> {
    let products = self.product_packages()?;
    let crates_dir = self.crates_dir();
    let prefix = if base_dir == Path::new(".") { None } else { Some(base_dir) };
    let format_rel = |rel: &Path| -> PathBuf {
      match prefix {
        | None => rel.to_path_buf(),
        | Some(base) => base.join(rel),
      }
    };
    let format_path = |abs: &Path| -> PathBuf {
      if let Ok(rel) = abs.strip_prefix(&self.workspace_root) {
        format_rel(rel)
      } else if let Ok(rel) = abs.strip_prefix(&crates_dir) {
        format_rel(&Path::new("crates").join(rel))
      } else {
        abs.to_path_buf()
      }
    };
    let mut roots: Vec<PathBuf> = products.into_iter().map(|pkg| format_path(&pkg.dir)).collect();
    let examples = self.workspace_root.join("examples");
    if examples.is_dir() {
      roots.push(format_path(&canonical(&examples)));
    }
    Ok(roots)
  }
}

/// Verifies that every `Cargo.toml` and `.rs` file under `crates/` belongs to a registered
/// workspace product crate.
///
/// `syn-check --workspace` runs independently of `xtask src-hygiene` (for example in
/// `check-lints`, `docs-check`, and `syn_check_at_base.sh`), so it enforces the same
/// fail-closed rule as `xtask`'s `workspace_crates`: do not skip dot-prefixed directories,
/// and follow symlinks (with a canonical-directory cycle guard) while skipping only `target`.
fn verify_no_unregistered_manifests(crates_dir: &Path, products: &[&PackageInfo]) -> Result<(), String> {
  if !crates_dir.is_dir() {
    return Ok(());
  }
  let mut walk = CratesTreeWalk {
    crates_dir,
    known: products.iter().map(|pkg| pkg.dir.as_path()).collect(),
    visited: BTreeSet::from([canonical(crates_dir)]),
    unregistered_manifests: Vec::new(),
    stray_rs: Vec::new(),
  };
  walk.visit(crates_dir, false)?;
  if !walk.unregistered_manifests.is_empty() {
    walk.unregistered_manifests.sort();
    return Err(format!("unregistered crate manifest(s) under crates/: {}", walk.unregistered_manifests.join(", ")));
  }
  if !walk.stray_rs.is_empty() {
    walk.stray_rs.sort();
    let total = walk.stray_rs.len();
    let shown = if total <= 20 {
      walk.stray_rs.join(", ")
    } else {
      format!("{} and {} more ({total} total)", walk.stray_rs[..20].join(", "), total - 20)
    };
    return Err(format!("stray Rust file(s) under crates/ outside any registered workspace crate: {shown}"));
  }
  Ok(())
}

struct CratesTreeWalk<'a> {
  crates_dir: &'a Path,
  known: BTreeSet<&'a Path>,
  visited: BTreeSet<PathBuf>,
  unregistered_manifests: Vec<String>,
  stray_rs: Vec<String>,
}

impl CratesTreeWalk<'_> {
  fn rel_path(&self, path: &Path) -> String {
    match path.strip_prefix(self.crates_dir) {
      | Ok(sub) => format!("crates/{}", sub.to_string_lossy().replace('\\', "/")),
      | Err(_) => path.to_string_lossy().replace('\\', "/"),
    }
  }

  fn visit(&mut self, dir: &Path, in_registered: bool) -> Result<(), String> {
    let canon_dir = canonical(dir);
    let is_registered_root = self.known.contains(canon_dir.as_path());
    let in_crate = in_registered || is_registered_root;
    let entries = fs::read_dir(dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
    for entry in entries {
      let entry = entry.map_err(|err| format!("failed to read entry in {}: {err}", dir.display()))?;
      let name = entry.file_name();
      let name_str = name.to_string_lossy();
      let path = entry.path();
      let meta = fs::metadata(&path).map_err(|err| format!("failed to inspect {}: {err}", path.display()))?;
      if meta.is_dir() {
        if name_str == "target" {
          continue;
        }
        let canon_sub = canonical(&path);
        if self.visited.insert(canon_sub) {
          self.visit(&path, in_crate)?;
        }
      } else if meta.is_file() {
        if name_str == "Cargo.toml" {
          if !is_registered_root {
            self.unregistered_manifests.push(self.rel_path(&path));
          }
        } else if !in_crate && path.extension().is_some_and(|ext| ext == "rs") {
          self.stray_rs.push(self.rel_path(&path));
        }
      }
    }
    Ok(())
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
