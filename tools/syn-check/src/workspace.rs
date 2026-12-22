use std::{
  cell::RefCell,
  collections::{HashMap, HashSet},
  fs, io,
  path::{Path, PathBuf},
  rc::Rc,
};

use crate::{
  cargo_targets::CargoTargets,
  paths, pub_api,
  rules::{
    cfg_std_forbid::ModuleGraph,
    internal_pub_fn::{
      caller_index::{CallerIndex, canonical_path},
      is_testkit_package_name,
    },
    module_wiring::module_dir::lexical,
  },
  run_error::RunError,
  source_file::SourceFile,
};

type ExportedLocationSet = HashSet<(PathBuf, usize)>;
type TargetCache = Vec<(Vec<PathBuf>, Rc<Result<CargoTargets, String>>)>;

/// Loads and caches source files, so that a rule can look at a file other
/// than the one being checked (for example a child module).
#[derive(Default)]
pub struct Workspace {
  cache: RefCell<HashMap<PathBuf, Option<Rc<SourceFile>>>>,
  /// The target lists read so far, with the package directories each covers.
  targets: RefCell<TargetCache>,
  /// Cached canonical `(file, ident_line)` locations exported by a crate's `src/lib.rs`.
  exported_locations: RefCell<HashMap<PathBuf, Option<Rc<ExportedLocationSet>>>>,
  /// Cached production caller index per crate root.
  crate_callers: RefCell<HashMap<PathBuf, Rc<CallerIndex>>>,
  /// Cached production caller index across all non-testkit crates in a workspace.
  workspace_callers: RefCell<HashMap<PathBuf, Rc<CallerIndex>>>,
  /// Cached canonical path keys for module resolution.
  canonical_keys: RefCell<HashMap<PathBuf, PathBuf>>,
  /// Cached module declaration graphs per crate `src` directory.
  module_graphs: RefCell<HashMap<PathBuf, Rc<ModuleGraph>>>,
}

impl Workspace {
  pub fn new() -> Self {
    Self::default()
  }

  /// The file at `path`, or `None` when it cannot be read.
  pub fn source(&self, path: &Path) -> Option<Rc<SourceFile>> {
    if let Some(cached) = self.cache.borrow().get(path) {
      return cached.clone();
    }
    let loaded = SourceFile::load(path).ok().map(Rc::new);
    self.cache.borrow_mut().insert(path.to_path_buf(), loaded.clone());
    loaded
  }

  /// `path` made absolute when it is relative and canonical when the file
  /// exists (resolving symlinks before collapsing `..`), falling back to
  /// lexical normalization when the file does not exist.
  pub(crate) fn canonical_key(&self, path: &Path) -> PathBuf {
    if let Some(cached) = self.canonical_keys.borrow().get(path) {
      return cached.clone();
    }
    let absolute = if path.is_absolute() {
      path.to_path_buf()
    } else {
      std::env::current_dir().map_or_else(|_| path.to_path_buf(), |dir| dir.join(path))
    };
    let key = fs::canonicalize(&absolute).unwrap_or_else(|_| lexical(&absolute));
    self.canonical_keys.borrow_mut().insert(path.to_path_buf(), key.clone());
    key
  }

  /// Cached `ModuleGraph` for the crate whose `src` directory is `src`.
  pub(crate) fn module_graph(&self, src: &Path) -> Rc<ModuleGraph> {
    let key = self.canonical_key(src);
    if let Some(cached) = self.module_graphs.borrow().get(&key) {
      return Rc::clone(cached);
    }
    let graph = Rc::new(ModuleGraph::of_src(&key, self));
    self.module_graphs.borrow_mut().insert(key, Rc::clone(&graph));
    graph
  }

  /// The lib and bin targets of the workspace that holds the package in
  /// `crate_dir`. `cargo metadata` runs once per workspace; a failure is kept
  /// for that package, so it is reported the same way for each file.
  pub(crate) fn cargo_targets(&self, crate_dir: &Path) -> Rc<Result<CargoTargets, String>> {
    let key = fs::canonicalize(crate_dir).unwrap_or_else(|_| crate_dir.to_path_buf());
    let cached =
      self.targets.borrow().iter().find(|(dirs, _)| dirs.contains(&key)).map(|(_, targets)| Rc::clone(targets));
    if let Some(targets) = cached {
      return targets;
    }
    let targets = CargoTargets::read(crate_dir);
    let mut dirs = targets
      .as_ref()
      .map(|targets| {
        let mut all = targets.package_dirs.clone();
        all.push(targets.workspace_root.clone());
        all
      })
      .unwrap_or_default();
    dirs.push(key);
    let targets = Rc::new(targets);
    self.targets.borrow_mut().push((dirs, Rc::clone(&targets)));
    targets
  }

  /// Cargo package name for `crate_dir`, resolved from `CargoTargets` when the
  /// workspace metadata is readable and falling back to `[package].name` in
  /// `crate_dir/Cargo.toml` when inspecting an extracted crate tree without a
  /// workspace root manifest.
  pub fn package_name(&self, crate_dir: &Path) -> Option<String> {
    if let Ok(targets) = self.cargo_targets(crate_dir).as_ref()
      && let Some(name) = targets.package_name(crate_dir)
    {
      return Some(name.to_string());
    }
    pub_api::read_package_name(crate_dir)
  }

  /// Canonical `(file, ident_line)` locations publicly exported by `crate_dir/src/lib.rs`.
  pub(crate) fn exported_locations(&self, crate_dir: &Path) -> Option<Rc<ExportedLocationSet>> {
    let key = canonical_path(crate_dir);
    if let Some(cached) = self.exported_locations.borrow().get(&key) {
      return cached.clone();
    }
    let computed = pub_api::collect_crate_locations(crate_dir).ok().map(|locations| {
      let mut set = HashSet::new();
      for locs in locations.values() {
        for (file, line) in locs {
          set.insert((canonical_path(file), *line));
        }
      }
      Rc::new(set)
    });
    self.exported_locations.borrow_mut().insert(key, computed.clone());
    computed
  }

  /// Production caller index for all non-test `.rs` files under `crate_dir/src`.
  ///
  /// Returns an error if directory traversal fails and does not cache an
  /// incomplete scan.
  pub(crate) fn crate_caller_index(&self, crate_dir: &Path) -> Result<Rc<CallerIndex>, String> {
    let key = canonical_path(crate_dir);
    if let Some(cached) = self.crate_callers.borrow().get(&key) {
      return Ok(Rc::clone(cached));
    }
    let src_dir = crate_dir.join("src");
    let files =
      collect_prod_rust_files(&src_dir).map_err(|err| format!("failed to scan {}: {err}", src_dir.display()))?;
    let index = Rc::new(CallerIndex::from_files(&files, self));
    self.crate_callers.borrow_mut().insert(key, Rc::clone(&index));
    Ok(index)
  }

  /// Production caller index for all non-testkit product crates under `workspace_root/crates/`.
  ///
  /// Uses `CargoTargets` (`cargo metadata --no-deps`) so crate depth and directory
  /// names do not affect discovery or testkit filtering. Returns an error if
  /// metadata or directory traversal fails and does not cache an incomplete scan.
  pub(crate) fn workspace_caller_index(&self, workspace_root: &Path) -> Result<Rc<CallerIndex>, String> {
    let key = canonical_path(workspace_root);
    if let Some(cached) = self.workspace_callers.borrow().get(&key) {
      return Ok(Rc::clone(cached));
    }
    let targets = self.cargo_targets(workspace_root);
    let targets = targets.as_ref().as_ref().map_err(Clone::clone)?;
    let products = targets.product_packages()?;
    let mut files = Vec::new();
    for pkg in products {
      if is_testkit_package_name(&pkg.name) {
        continue;
      }
      let src_dir = pkg.dir.join("src");
      let crate_files =
        collect_prod_rust_files(&src_dir).map_err(|err| format!("failed to scan {}: {err}", src_dir.display()))?;
      files.extend(crate_files);
    }
    let index = Rc::new(CallerIndex::from_files(&files, self));
    self.workspace_callers.borrow_mut().insert(key, Rc::clone(&index));
    Ok(index)
  }

  /// Every `.rs` file under the roots, sorted. A root may be a file.
  ///
  /// `target`, and directories whose name starts with a dot, are skipped.
  pub fn discover(roots: &[PathBuf]) -> Result<Vec<PathBuf>, RunError> {
    let mut files = Vec::new();
    for root in roots {
      let io_error = |error| RunError::Io(root.clone(), error);
      if fs::metadata(root).map_err(io_error)?.is_dir() {
        collect(root, &mut files).map_err(io_error)?;
      } else {
        files.push(root.clone());
      }
    }
    files.sort();
    files.dedup();
    Ok(files)
  }
}

fn collect(dir: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
  for entry in fs::read_dir(dir)? {
    let path = entry?.path();
    if path.is_dir() {
      let name = path.file_name().and_then(|name| name.to_str()).unwrap_or("");
      if name == "target" || name.starts_with('.') {
        continue;
      }
      collect(&path, files)?;
    } else if path.extension().is_some_and(|extension| extension == "rs") {
      files.push(path);
    }
  }
  Ok(())
}

fn collect_prod_rust_files(src_dir: &Path) -> io::Result<Vec<PathBuf>> {
  if !src_dir.is_dir() {
    return Ok(Vec::new());
  }
  let mut raw = Vec::new();
  collect(src_dir, &mut raw)?;
  Ok(
    raw.into_iter().filter(|path| !paths::is_test_or_build_output(path) && !paths::is_bench_or_example(path)).collect(),
  )
}
