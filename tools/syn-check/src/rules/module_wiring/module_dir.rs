//! Where module files are, following rustc's module file lookup
//! (`rustc_expand::module`).

use std::{
  path::{Component, Path, PathBuf},
  rc::Rc,
};

use proc_macro2::{TokenStream, TokenTree};
use syn::{Attribute, Expr, ExprLit, Item, ItemMod, Lit, Meta, Token, ext::IdentExt, punctuated::Punctuated};

use module_file_domain::reads_own_dir;

use crate::{source_file::SourceFile, workspace::Workspace};

/// The directory where a module looks up the files of its `mod foo;`
/// declarations. rustc keeps the same pair as `dir_path` and
/// `DirOwnership::Owned { relative }`.
#[derive(Clone)]
pub(crate) struct ModuleDir {
  dir: PathBuf,
  /// The module name of a non-mod-rs file `foo.rs`, whose children are
  /// under `foo/` when it is loaded by name. `None` for a crate root, a
  /// `mod.rs`, and an inline module.
  relative: Option<String>,
  /// The file is loaded by its name, not by `#[path]`.
  loaded_by_name: bool,
}

impl ModuleDir {
  /// The directory of a file whose `mod foo;` items read from `dir` itself: a
  /// crate root, a `mod.rs`, or a file loaded by `#[path]`.
  pub(crate) fn own(dir: PathBuf) -> Self {
    Self { dir, relative: None, loaded_by_name: false }
  }

  /// The directory of the file `<dir>/<stem>.rs`, loaded by its name or by
  /// `#[path]`.
  pub(crate) fn file(dir: PathBuf, stem: &str, loaded_by_name: bool) -> Self {
    Self { dir, relative: Some(stem.to_string()), loaded_by_name }
  }

  /// The directory of an inline module `mod foo { ... }` declared here.
  pub(super) fn inline_child(&self, module: &ItemMod) -> Self {
    let dir = match path_value(module) {
      // rustc は inline モジュールの #[path] をディレクトリとして扱い、relative を足さずに連結する。
      | Some(path) => self.dir.join(path),
      | None => self.children_dir().join(module.ident.unraw().to_string()),
    };
    Self::own(dir)
  }

  /// Every directory an inline module `mod foo { ... }` declared here may read
  /// its child files from: each `#[path]` and `path` inside `cfg_attr`, and
  /// without a plain `#[path]` the directory named after `foo`. `None` when a
  /// path attribute cannot be read.
  pub(crate) fn inline_children(&self, module: &ItemMod) -> Option<Vec<Self>> {
    let paths = path_attributes(module)?;
    let mut dirs: Vec<Self> = paths.iter().map(|path| Self::own(self.dir.join(path))).collect();
    if path_value(module).is_none() {
      dirs.push(Self::own(self.children_dir().join(module.ident.unraw().to_string())));
    }
    Some(dirs)
  }

  /// The file of `mod foo;` declared here. `None` when no file is found or
  /// when both `foo.rs` and `foo/mod.rs` exist.
  pub(super) fn file_child(&self, module: &ItemMod, workspace: &Workspace) -> Option<Rc<SourceFile>> {
    if let Some(path) = path_value(module) {
      return workspace.source(&self.base(true).join(path));
    }
    let name = module.ident.unraw().to_string();
    let base = self.children_dir();
    let default = workspace.source(&base.join(format!("{name}.rs")));
    let secondary = workspace.source(&base.join(&name).join("mod.rs"));
    match (default, secondary) {
      | (Some(file), None) | (None, Some(file)) => Some(file),
      | _ => None,
    }
  }

  /// Every file a `mod foo;` declared here may load: its `#[path]`, each
  /// `path` inside `cfg_attr` (the predicate is not evaluated), and without a
  /// plain `#[path]` the files named after it. `..` is removed lexically.
  /// Each file comes with whether it is loaded by name. `None` when an
  /// attribute gives a path that cannot be read.
  pub(crate) fn declared_files(&self, module: &ItemMod) -> Option<Vec<(PathBuf, bool)>> {
    let paths = path_attributes(module)?;
    let base = self.base(true);
    let mut files: Vec<(PathBuf, bool)> = paths.iter().map(|path| (base.join(path), false)).collect();
    if path_value(module).is_none() {
      let name = module.ident.unraw().to_string();
      let children = self.children_dir();
      files.extend([(children.join(format!("{name}.rs")), true), (children.join(&name).join("mod.rs"), true)]);
    }
    Some(files)
  }

  fn children_dir(&self) -> PathBuf {
    self.base(false)
  }

  /// Where a `mod foo;` here reads its file from: the file's own directory
  /// for a `#[path]` and for a file not loaded by name, and the directory named
  /// after a file loaded by name otherwise.
  fn base(&self, has_path: bool) -> PathBuf {
    match &self.relative {
      | Some(relative) if !reads_own_dir(self.loaded_by_name, has_path) => self.dir.join(relative),
      | _ => self.dir.clone(),
    }
  }
}

/// Every `path = ".."` value on `module`, including those inside `cfg_attr`.
/// `None` when a path attribute cannot be read.
fn path_attributes(module: &ItemMod) -> Option<Vec<String>> {
  let mut paths = Vec::new();
  for attr in &module.attrs {
    if attr.path().is_ident("path") {
      paths.push(string_value(&attr.meta)?);
    } else if attr.path().is_ident("cfg_attr") {
      cfg_attr_paths(&attr.meta, &mut paths)?;
    }
  }
  Some(paths)
}

/// The `path = ".."` values inside a `#[cfg_attr(..)]`, also through a nested
/// `cfg_attr`. The predicate is anything up to the first top-level comma, so
/// it is skipped as tokens instead of parsed as a `Meta`. `None` when an
/// attribute after it cannot be read.
fn cfg_attr_paths(meta: &Meta, paths: &mut Vec<String>) -> Option<()> {
  let Meta::List(list) = meta else {
    return Some(());
  };
  for tokens in top_level_parts(&list.tokens).into_iter().skip(1) {
    let meta: Meta = syn::parse2(tokens).ok()?;
    if meta.path().is_ident("path") {
      paths.push(string_value(&meta)?);
    } else if meta.path().is_ident("cfg_attr") {
      cfg_attr_paths(&meta, paths)?;
    }
  }
  Some(())
}

/// Tokens split at the commas outside any group.
pub(crate) fn top_level_parts(tokens: &TokenStream) -> Vec<TokenStream> {
  let mut parts = Vec::new();
  let mut current = TokenStream::new();
  for token in tokens.clone() {
    if matches!(&token, TokenTree::Punct(punct) if punct.as_char() == ',') {
      parts.push(std::mem::take(&mut current));
    } else {
      current.extend(std::iter::once(token));
    }
  }
  if !current.is_empty() {
    parts.push(current);
  }
  parts
}

/// `path` without `.` and `..`, worked out without reading the file system. A
/// `#[path]` with `..` names this file unless a directory on the way is a
/// symbolic link.
pub(crate) fn lexical(path: &Path) -> PathBuf {
  let mut normal = PathBuf::new();
  for component in path.components() {
    match component {
      | Component::CurDir => {},
      | Component::ParentDir if normal.file_name().is_some() => {
        normal.pop();
      },
      | other => normal.push(other),
    }
  }
  normal
}

/// What the checked file is in its module tree.
pub(crate) struct FileModule {
  pub(crate) dir: ModuleDir,
}

impl FileModule {
  /// `lib.rs` and `main.rs` are crate roots. `mod.rs` is the module named
  /// after its directory. Any other `foo.rs` is the module `foo` when a
  /// parent file declares `mod foo;` for it, and a crate root otherwise.
  pub(crate) fn of(file: &SourceFile, workspace: &Workspace) -> Self {
    let dir = file.path().parent().unwrap_or(Path::new("")).to_path_buf();
    let stem = file.path().file_stem().and_then(|stem| stem.to_str());
    match (file.file_name(), stem) {
      | ("mod.rs", _) => Self { dir: ModuleDir::own(dir) },
      | ("lib.rs" | "main.rs", _) | (_, None) => Self::crate_root(dir),
      | (_, Some(stem)) if is_declared(&dir, stem, workspace) => Self { dir: ModuleDir::file(dir, stem, true) },
      | (_, Some(stem)) => Self { dir: ModuleDir::file(dir, stem, false) },
    }
  }

  fn crate_root(dir: PathBuf) -> Self {
    Self { dir: ModuleDir::own(dir) }
  }
}

/// A `#[path]` on a module declaration.
pub(super) enum PathAttribute {
  /// `#[path = "..."]` with its value.
  Plain(String),
  /// `path = "..."` inside `#[cfg_attr(...)]`.
  CfgAttr,
}

impl PathAttribute {
  pub(super) fn of(attr: &Attribute) -> Option<Self> {
    if attr.path().is_ident("path") {
      return string_value(&attr.meta).map(Self::Plain);
    }
    (attr.path().is_ident("cfg_attr") && cfg_attr_sets_path(&attr.meta)).then_some(Self::CfgAttr)
  }
}

/// Whether some file in an ancestor directory declares `mod <stem>;` for the
/// file `<dir>/<stem>.rs`: a `lib.rs`, `main.rs` or `mod.rs`, or the
/// non-mod-rs file named after the directory, possibly through inline modules.
fn is_declared(dir: &Path, stem: &str, workspace: &Workspace) -> bool {
  let mut inline_path: Vec<String> = Vec::new();
  let mut ancestor = dir;
  loop {
    for mod_rs in ["lib.rs", "main.rs", "mod.rs"] {
      if declares(&ancestor.join(mod_rs), &inline_path, stem, workspace) {
        return true;
      }
    }
    let (Some(name), Some(parent)) = (ancestor.file_name().and_then(|name| name.to_str()), ancestor.parent()) else {
      return false;
    };
    if declares(&parent.join(format!("{name}.rs")), &inline_path, stem, workspace) {
      return true;
    }
    inline_path.insert(0, name.to_string());
    ancestor = parent;
  }
}

fn declares(file: &Path, inline_path: &[String], stem: &str, workspace: &Workspace) -> bool {
  workspace
    .source(file)
    .is_some_and(|source| source.ast().is_some_and(|ast| declares_in(&ast.items, inline_path, stem)))
}

fn declares_in(items: &[Item], inline_path: &[String], stem: &str) -> bool {
  let mut unpathed_mods = items.iter().filter_map(|item| match item {
    | Item::Mod(module) if path_value(module).is_none() => Some(module),
    | _ => None,
  });
  match inline_path.split_first() {
    | None => unpathed_mods.any(|module| module.content.is_none() && module.ident.unraw() == stem),
    | Some((next, rest)) => unpathed_mods.any(|module| {
      module.ident.unraw() == next.as_str()
        && module.content.as_ref().is_some_and(|(_, items)| declares_in(items, rest, stem))
    }),
  }
}

/// The value of a plain `#[path = "..."]` on `module`.
fn path_value(module: &ItemMod) -> Option<String> {
  module.attrs.iter().find(|attr| attr.path().is_ident("path")).and_then(|attr| string_value(&attr.meta))
}

fn string_value(meta: &Meta) -> Option<String> {
  match meta {
    | Meta::NameValue(name_value) => match &name_value.value {
      | Expr::Lit(ExprLit { lit: Lit::Str(value), .. }) => Some(value.value()),
      | _ => None,
    },
    | _ => None,
  }
}

/// Whether a `cfg_attr(<predicate>, <attr>...)` sets `path`, also through a
/// nested `cfg_attr`.
fn cfg_attr_sets_path(meta: &Meta) -> bool {
  let Meta::List(list) = meta else {
    return false;
  };
  list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated).is_ok_and(|metas| {
    metas.iter().skip(1).any(|meta| match meta {
      | Meta::NameValue(name_value) => name_value.path.is_ident("path"),
      | Meta::List(nested) if nested.path.is_ident("cfg_attr") => cfg_attr_sets_path(meta),
      | _ => false,
    })
  })
}
