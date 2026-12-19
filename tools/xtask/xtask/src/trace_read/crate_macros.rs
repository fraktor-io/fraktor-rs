// SPDX-License-Identifier: Apache-2.0
//! Which built-in expression macros a crate may replace, read from every Rust file of the crate
//! without resolving any name (#1435).
use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
};

use syn::{
  ext::IdentExt,
  visit::{self, Visit},
  Ident, ItemExternCrate, ItemMacro, ItemUse, UseTree,
};

use super::readable::EXPRESSION_MACROS;

fn key(ident: &Ident) -> String {
  ident.unraw().to_string()
}

const STANDARD: [&str; 3] = ["std", "core", "alloc"];

/// The built-in expression macros that some item of the crate defines or imports under the same
/// name. Where it lies and whether it reaches the test does not matter.
#[derive(Default)]
pub(super) struct Replaced {
  names: BTreeSet<String>,
  /// A `#[macro_use] extern crate` of another crate, or a file the scan cannot read, may replace
  /// every one of them.
  all:   bool,
}

impl Replaced {
  pub(super) fn contains(&self, name: &str) -> bool {
    self.all || self.names.contains(name)
  }

  /// Reads every Rust file of the packages that hold `dirs`, leaving out `target` and nested
  /// packages.
  pub(super) fn scan(dirs: &[&Path]) -> Self {
    let mut replaced = Self::default();
    let mut packages = BTreeSet::new();
    for package in dirs.iter().filter_map(|dir| package(dir)) {
      if packages.insert(package.clone()) {
        replaced.walk(&package);
      }
    }
    replaced
  }

  fn walk(&mut self, dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
      self.all = true;
      return;
    };
    for entry in entries.flatten() {
      let path = entry.path();
      if path.is_dir() {
        let name = entry.file_name();
        let skipped = name == "target" || name.to_string_lossy().starts_with('.') || path.join("Cargo.toml").is_file();
        if !skipped {
          self.walk(&path);
        }
      } else if path.extension().is_some_and(|ext| ext == "rs") {
        self.read(&path);
      }
    }
  }

  fn read(&mut self, path: &Path) {
    let Ok(text) = fs::read_to_string(path) else {
      self.all = true;
      return;
    };
    let candidate = text.contains("macro_rules")
      || text.contains("macro_use")
      || EXPRESSION_MACROS.iter().any(|name| imports_textually(&text, name));
    if !candidate {
      return;
    }
    match syn::parse_file(&text) {
      | Ok(file) => self.visit_file(&file),
      | Err(_) => self.all = true,
    }
  }

  fn use_tree(&mut self, tree: &UseTree, root: Option<&str>) {
    let standard = |root: Option<&str>| root.is_some_and(|root| STANDARD.contains(&root));
    match tree {
      | UseTree::Path(path) => {
        let first = key(&path.ident);
        self.use_tree(&path.tree, Some(root.unwrap_or(&first)));
      },
      | UseTree::Name(name) => {
        let name = key(&name.ident);
        if EXPRESSION_MACROS.contains(&name.as_str()) && !standard(root) {
          self.names.insert(name);
        }
      },
      | UseTree::Rename(rename) => {
        let alias = key(&rename.rename);
        if EXPRESSION_MACROS.contains(&alias.as_str()) && !(standard(root) && key(&rename.ident) == alias) {
          self.names.insert(alias);
        }
      },
      | UseTree::Group(group) => group.items.iter().for_each(|item| self.use_tree(item, root)),
      | UseTree::Glob(_) => {},
    }
  }
}

impl Visit<'_> for Replaced {
  fn visit_item_macro(&mut self, item: &ItemMacro) {
    if let Some(name) = item.ident.as_ref().filter(|_| item.mac.path.is_ident("macro_rules")).map(key) {
      if EXPRESSION_MACROS.contains(&name.as_str()) {
        self.names.insert(name);
      }
    }
    visit::visit_item_macro(self, item);
  }

  fn visit_item_extern_crate(&mut self, item: &ItemExternCrate) {
    let macro_use = item.attrs.iter().any(|attr| attr.path().is_ident("macro_use"));
    if macro_use && !STANDARD.contains(&key(&item.ident).as_str()) {
      self.all = true;
    }
  }

  fn visit_item_use(&mut self, item: &ItemUse) {
    self.use_tree(&item.tree, None);
  }
}

/// The nearest directory at or above `dir` that holds a `Cargo.toml`.
fn package(dir: &Path) -> Option<PathBuf> {
  dir.ancestors().find(|ancestor| ancestor.join("Cargo.toml").is_file()).map(Path::to_path_buf)
}

/// `name` follows `::`, `{`, `,` or `as` and comes before `;`, `,` or `}`, as the last segment or
/// the alias of a `use` path would.
fn imports_textually(text: &str, name: &str) -> bool {
  let word = |c: char| c.is_alphanumeric() || c == '_';
  text.match_indices(name).any(|(start, _)| {
    let before = text[..start].trim_end();
    let after = text[start + name.len()..].trim_start();
    let whole = !text[..start].ends_with(word) && !text[start + name.len()..].starts_with(word);
    let led = before.ends_with("::") || before.ends_with('{') || before.ends_with(',') || before.ends_with(" as");
    whole && led && after.starts_with([';', ',', '}'])
  })
}
