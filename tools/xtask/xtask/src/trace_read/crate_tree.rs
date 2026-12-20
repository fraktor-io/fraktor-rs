// SPDX-License-Identifier: Apache-2.0
//! Discover crate roots, out-of-line module trees and manifest dependencies for `trace-read`
//! (#1825).
use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use syn::{Expr, Item, ItemMod, Lit, Meta};

use super::{
  key,
  manifest::{dependencies, Dependency},
  reach,
};

/// A module: the file that holds it, the inline `mod` names inside that file, the directory its
/// out-of-line `mod` children live in and the root of its crate, both unknown when the file is not
/// found under a crate root, and the manifest whose dependencies its paths may name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Module {
  file:     PathBuf,
  inline:   Vec<String>,
  dir:      Option<PathBuf>,
  root:     Option<PathBuf>,
  manifest: Option<PathBuf>,
}

impl Module {
  pub(super) fn child(&self, name: String) -> Module {
    let mut inline = self.inline.clone();
    inline.push(name);
    Module { inline, ..self.clone() }
  }

  pub(super) fn manifest(&self) -> Option<&Path> {
    self.manifest.as_deref()
  }

  pub(super) fn root(&self) -> Option<&Path> {
    self.root.as_deref()
  }

  fn top(file: PathBuf, dir: Option<PathBuf>, root: Option<PathBuf>, manifest: Option<PathBuf>) -> Module {
    Module { file, inline: Vec::new(), dir, root, manifest }
  }
}

/// The modules of one crate: its root and, for each out-of-line module file, the module it holds
/// and the module that declares it. A file declared twice maps to `None`.
pub(super) struct Tree {
  pub(super) root:       Module,
  pub(super) files:      BTreeMap<PathBuf, Option<(Module, Module)>>,
  pub(super) incomplete: bool,
}

/// A crate root and the manifest whose dependencies its modules may name.
type TreeKey = (PathBuf, Option<PathBuf>);

/// Parsed files, crate trees and manifests, shared by every registration of one run.
#[derive(Default)]
pub(super) struct Crates {
  files:        RefCell<BTreeMap<PathBuf, Result<Rc<syn::File>, String>>>,
  trees:        RefCell<BTreeMap<TreeKey, Rc<Tree>>>,
  dependencies: RefCell<BTreeMap<PathBuf, Rc<BTreeMap<String, Dependency>>>>,
}

fn path_attr(item: &ItemMod) -> Result<Option<String>, ()> {
  let mut found = None;
  for attr in &item.attrs {
    if attr.path().is_ident("cfg_attr") {
      return Err(());
    }
    if !attr.path().is_ident("path") {
      continue;
    }
    let Meta::NameValue(value) = &attr.meta else { return Err(()) };
    let Expr::Lit(lit) = &value.value else { return Err(()) };
    let Lit::Str(path) = &lit.lit else { return Err(()) };
    if found.replace(path.value()).is_some() {
      return Err(());
    }
  }
  Ok(found)
}

/// The file an out-of-line `mod` declared in `at` loads: `#[path]` relative to the declaring file,
/// or `name.rs` or `name/mod.rs` under the module's directory, but never both.
fn mod_file(at: &Module, item: &ItemMod) -> Option<Module> {
  let dir = at.dir.as_ref()?;
  let (file, dir) = match path_attr(item).ok()? {
    | Some(path) if at.inline.is_empty() => {
      let file = at.file.parent()?.join(path);
      let dir = file.parent()?.to_owned();
      (file, dir)
    },
    | Some(_) => return None,
    | None => {
      let base = at.inline.iter().fold(dir.clone(), |dir, name| dir.join(name));
      let name = key(&item.ident);
      let flat = base.join(format!("{name}.rs"));
      let nested = base.join(&name).join("mod.rs");
      match (flat.is_file(), nested.is_file()) {
        | (true, false) => (flat, base.join(name)),
        | (false, true) => (nested, base.join(name)),
        | _ => return None,
      }
    },
  };
  Some(Module::top(file.canonicalize().ok()?, Some(dir), at.root.clone(), at.manifest.clone()))
}

fn compiled(items: &[Item]) -> impl Iterator<Item = &Item> {
  items.iter().filter(|item| reach::compiled(reach::item_attrs(item)))
}

/// The crate roots a file under `package` can belong to, by the directory it is in.
fn roots(package: &Path, source: &Path) -> Vec<PathBuf> {
  let Ok(relative) = source.strip_prefix(package) else { return Vec::new() };
  let parts: Vec<_> = relative.iter().filter_map(|part| part.to_str()).collect();
  let entries = |dir: PathBuf| -> Vec<PathBuf> {
    let Ok(read) = fs::read_dir(&dir) else { return Vec::new() };
    let mut found: Vec<PathBuf> = read
      .filter_map(|entry| entry.ok().map(|entry| entry.path()))
      .map(|path| if path.is_dir() { path.join("main.rs") } else { path })
      .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
      .collect();
    found.sort();
    found
  };
  match parts.as_slice() {
    | ["src", "bin", ..] => entries(package.join("src/bin")),
    | ["src", ..] => vec![package.join("src/lib.rs"), package.join("src/main.rs")],
    | [dir @ ("tests" | "examples" | "benches"), ..] => entries(package.join(dir)),
    | _ => Vec::new(),
  }
}

impl Crates {
  pub(super) fn parse_result(&self, file: &Path) -> Result<Rc<syn::File>, String> {
    if let Some(parsed) = self.files.borrow().get(file) {
      return parsed.clone();
    }
    let parsed = fs::read_to_string(file)
      .map_err(|e| e.to_string())
      .and_then(|code| syn::parse_file(&code).map(Rc::new).map_err(|e| e.to_string()));
    self.files.borrow_mut().insert(file.to_owned(), parsed.clone());
    parsed
  }

  fn parse(&self, file: &Path) -> Option<Rc<syn::File>> {
    self.parse_result(file).ok()
  }

  pub(super) fn tree(&self, root: &Path, manifest: Option<&Path>) -> Rc<Tree> {
    let cache = (root.to_owned(), manifest.map(Path::to_path_buf));
    if let Some(tree) = self.trees.borrow().get(&cache) {
      return Rc::clone(tree);
    }
    let tree = Rc::new(self.crawl(root, manifest));
    self.trees.borrow_mut().insert(cache, Rc::clone(&tree));
    tree
  }

  pub(super) fn dependencies(&self, manifest: &Path) -> Rc<BTreeMap<String, Dependency>> {
    if let Some(found) = self.dependencies.borrow().get(manifest) {
      return Rc::clone(found);
    }
    let found = Rc::new(dependencies(manifest));
    self.dependencies.borrow_mut().insert(manifest.to_owned(), Rc::clone(&found));
    found
  }

  fn crawl(&self, root: &Path, manifest: Option<&Path>) -> Tree {
    let dir = root.parent().map(Path::to_path_buf);
    let top = Module::top(root.to_owned(), dir, Some(root.to_owned()), manifest.map(Path::to_path_buf));
    let mut files = BTreeMap::new();
    let mut incomplete = false;
    let mut pending = vec![top.clone()];
    while let Some(module) = pending.pop() {
      let Some(parsed) = self.parse(&module.file) else {
        incomplete = true;
        continue;
      };
      let mut stack = vec![(module, parsed.items.as_slice())];
      while let Some((at, items)) = stack.pop() {
        for item in compiled(items) {
          let Item::Mod(declared) = item else { continue };
          if let Some((_, inner)) = &declared.content {
            stack.push((at.child(key(&declared.ident)), inner));
          } else if let Some(child) = mod_file(&at, declared) {
            if child.file == root || files.contains_key(&child.file) {
              files.insert(child.file.clone(), None);
            } else {
              files.insert(child.file.clone(), Some((child.clone(), at.clone())));
              pending.push(child);
            }
          } else {
            incomplete = true;
          }
        }
      }
    }
    Tree { root: top, files, incomplete }
  }

  /// Discover the module holding `source` by walking down from the one crate root that declares
  /// it, and cache the manifest dependencies its paths may name (#1825).
  pub(super) fn discover(&self, source: &Path, manifest: Option<&Path>) -> Module {
    let package = source.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file());
    let manifest = manifest
      .map(Path::to_path_buf)
      .or_else(|| package.map(|dir| dir.join("Cargo.toml")))
      .and_then(|path| path.canonicalize().ok());
    if let Some(manifest_path) = manifest.as_deref() {
      let deps = self.dependencies(manifest_path);
      for dep in deps.values() {
        if let Dependency::Local { root, manifest: dep_manifest } = dep {
          if !root.as_os_str().is_empty() && !dep_manifest.as_os_str().is_empty() {
            continue;
          }
        }
      }
    }
    let outside = Module::top(source.to_owned(), None, None, manifest.clone());
    let Some(package) = package else { return outside };
    let mut found = Vec::new();
    for root in roots(package, source).into_iter().filter(|root| root.is_file()) {
      let Ok(root) = root.canonicalize() else { continue };
      let tree = self.tree(&root, manifest.as_deref());
      if tree.incomplete && root != source && !tree.files.contains_key(source) {
        continue;
      }
      if root == source {
        found.push(tree.root.clone());
      } else if let Some(entry) = tree.files.get(source) {
        found.push(entry.as_ref().map_or_else(|| outside.clone(), |(module, _)| module.clone()));
      }
    }
    match found.len() {
      | 1 => {
        let module = found.remove(0);
        if module.root().is_some() {
          module
        } else {
          outside
        }
      },
      | _ => outside,
    }
  }
}
