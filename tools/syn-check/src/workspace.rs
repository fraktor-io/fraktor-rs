use std::{
  cell::RefCell,
  collections::HashMap,
  fs, io,
  path::{Path, PathBuf},
  rc::Rc,
};

use crate::{cargo_targets::CargoTargets, run_error::RunError, source_file::SourceFile};

/// Loads and caches source files, so that a rule can look at a file other
/// than the one being checked (for example a child module).
#[derive(Default)]
pub struct Workspace {
  cache: RefCell<HashMap<PathBuf, Option<Rc<SourceFile>>>>,
  /// The target lists read so far, with the package directories each covers.
  targets: RefCell<Vec<(Vec<PathBuf>, Rc<Result<CargoTargets, String>>)>>,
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
    let mut dirs = targets.as_ref().map(|targets| targets.package_dirs.clone()).unwrap_or_default();
    dirs.push(key);
    let targets = Rc::new(targets);
    self.targets.borrow_mut().push((dirs, Rc::clone(&targets)));
    targets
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
