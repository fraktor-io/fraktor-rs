use std::{
  collections::HashMap,
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use syn::{
  AttrStyle, Attribute, Expr, Item, ItemMod, ItemUse, Lit, Meta, MetaList, UseTree,
  visit::{self, Visit},
};

use super::module_wiring::module_dir::{FileModule, ModuleDir};
use crate::{
  ast, check_context::CheckContext, layout::Layout, paths, position::Position, remediation::Remediation, rule::Rule,
  sink::Sink, source_file::SourceFile, workspace::Workspace,
};

/// Forbids `#[cfg(feature = "std")]` and `use std::...` in platform-independent
/// code. Ported from the old `cfg-std-forbid-lint` (`cfg_std_forbid`), which
/// already ran on syn.
pub(crate) struct CfgStdForbid;

impl Rule for CfgStdForbid {
  fn id(&self) -> &'static str {
    "cfg-std-forbid"
  }

  fn help(&self) -> &'static str {
    "Keep `kernel` `no_std`-compatible: move `std`-dependent code into `adaptor`, replace `std::` imports with `core::`/`alloc::`, and import `Arc`/`Weak` from `crate::kernel::sync` without suppression comments."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let Some(ast) = file.ast() else {
      return;
    };
    let in_scope = match cx.layout {
      | Layout::Legacy => lint_enabled_for(file, cx.workspace),
      | Layout::Ng => paths::is_ng_module_source(file.path(), "kernel"),
    };
    if !in_scope {
      return;
    }

    let check_alloc_arc = matches!(cx.layout, Layout::Ng) && !is_kernel_sync_file(file.path());
    let mut visitor =
      Visitor { findings: Vec::new(), allow_std: ast.attrs.iter().any(attr_is_cfg_test), check_alloc_arc };
    visitor.visit_file(ast);
    // The exemption walks the declarations around the file, so it is decided only when needed.
    if visitor.findings.is_empty() || declared_only_for_tests(file.path(), cx.workspace) {
      return;
    }
    for (at, kind) in visitor.findings {
      sink.report_with_help(at, kind.message(cx.layout), kind.help(cx.layout));
    }
  }
}

struct Visitor {
  findings: Vec<(Position, Violation)>,
  /// Inside an item, or after an attribute, that `cfg(test)` guards.
  allow_std: bool,
  /// Whether to also forbid direct `use alloc::sync::{Arc, Weak}` in ng kernel files.
  check_alloc_arc: bool,
}

impl<'ast> Visit<'ast> for Visitor {
  fn visit_attribute(&mut self, attr: &'ast Attribute) {
    if !self.allow_std && !attr_is_cfg_test(attr) && is_forbidden_cfg(attr) {
      self.findings.push((ast::start(attr), Violation::CfgStd));
    }
  }

  fn visit_item(&mut self, item: &'ast Item) {
    let prev = self.allow_std;
    self.allow_std = prev || ast::item_attrs(item).iter().any(attr_is_cfg_test);
    if !self.allow_std
      && let Item::Use(item_use) = item
    {
      if use_tree_contains_std(item_use) {
        self.findings.push((ast::start(item_use), Violation::UseStd));
      } else if self.check_alloc_arc && use_tree_contains_alloc_sync_arc(item_use) {
        self.findings.push((ast::start(item_use), Violation::UseAllocSyncArc));
      }
    }
    visit::visit_item(self, item);
    self.allow_std = prev;
  }
}

enum Violation {
  CfgStd,
  UseStd,
  UseAllocSyncArc,
}

impl Violation {
  fn message(&self, layout: Layout) -> String {
    let destination = match layout {
      | Layout::Legacy => "std 対応クレート",
      | Layout::Ng => "adaptor モジュール",
    };
    match self {
      | Self::CfgStd => format!(
        "`#[cfg(feature = \"std\")]` の使用が検出されました。std に依存するコードは{destination}へ移してください"
      ),
      | Self::UseStd => format!(
        "`use std::...` の使用が検出されました。std のアイテムに依存するコードは{destination}へ移すか、`core` や `alloc` の代替を使ってください"
      ),
      | Self::UseAllocSyncArc => {
        "`use alloc::sync::{Arc, Weak}` の直接使用が検出されました。thumbv6m（`portable_atomic_util`）互換を保つため `crate::kernel::sync::{Arc, Weak}` を使ってください（trait object 化は `Arc::from(Box::new(v) as Box<dyn ...>)`）".to_string()
      },
    }
  }

  fn help(&self, layout: Layout) -> Remediation {
    let destination = match layout {
      | Layout::Legacy => "the std-enabled crate",
      | Layout::Ng => "`adaptor`",
    };
    let text = match self {
      | Self::CfgStd => format!(
        "Move `std`-dependent logic into {destination} (behind a `port` trait if `kernel` calls it) and remove `#[cfg(feature = \"std\")]`."
      ),
      | Self::UseStd => format!(
        "Replace `use std::...` with `core::` or `alloc::` equivalents, or move the `std`-dependent code into {destination}."
      ),
      | Self::UseAllocSyncArc => {
        "Replace `use alloc::sync::{Arc, Weak}` with `use crate::kernel::sync::{Arc, Weak};` (for trait objects, use `Arc::from(Box::new(v) as Box<dyn ...>)`).".to_string()
      },
    };
    Remediation::from_non_empty(text)
  }
}

/// The old lint was `Allow` by default and ran where a crate turned it on.
/// This reads `#![deny]`, `#![warn]`, or `#![forbid]` from the file itself and
/// from the root of the crate that contains it.
fn lint_enabled_for(file: &SourceFile, workspace: &Workspace) -> bool {
  let enables = |attrs: &[Attribute]| attrs.iter().any(attr_enables_lint);
  if file.ast().is_some_and(|ast| enables(&ast.attrs)) {
    return true;
  }
  let Some(src) = file.path().ancestors().skip(1).find(|dir| dir.file_name().is_some_and(|name| name == "src")) else {
    return false;
  };
  ["lib.rs", "main.rs"]
    .iter()
    .any(|root| workspace.source(&src.join(root)).is_some_and(|root| root.ast().is_some_and(|ast| enables(&ast.attrs))))
}

fn attr_enables_lint(attr: &Attribute) -> bool {
  let is_level = ["deny", "warn", "forbid"].iter().any(|level| attr.path().is_ident(level));
  if !matches!(attr.style, AttrStyle::Inner(_)) || !is_level {
    return false;
  }
  match &attr.meta {
    | Meta::List(list) => {
      ast::meta_arguments(list).iter().any(|meta| matches!(meta, Meta::Path(path) if path.is_ident("cfg_std_forbid")))
    },
    | _ => false,
  }
}

/// Whether every `mod` item that loads this file is under `#[cfg(test)]`, on
/// the item itself or on a file that declares it, transitively.
///
/// rustc did not compile such a file into the old lint's view unless tests were
/// built, and a `cfg(test)` inline module was exempt. The exemption is carried
/// across the file boundary here. A file nothing declares is checked.
fn declared_only_for_tests(path: &Path, workspace: &Workspace) -> bool {
  Chain { workspace, verdicts: HashMap::new(), declarations: HashMap::new(), visiting: Vec::new() }.verdict(path)
}

/// One `mod` item that loads a file.
#[derive(Clone)]
struct Declaration {
  /// The file the item is in.
  file: PathBuf,
  /// The item is under `cfg(test)`.
  under_cfg_test: bool,
  /// The item loads the file by its name, not by `#[path]`.
  by_name: bool,
}

/// Decides whether files are built only with tests, and remembers the
/// declarations and the answer of each file.
struct Chain<'a> {
  workspace: &'a Workspace,
  verdicts: HashMap<PathBuf, bool>,
  declarations: HashMap<PathBuf, Rc<Vec<Declaration>>>,
  /// The files whose answer or declarations are being worked out. A cycle of
  /// `mod` items is not a test-only chain.
  visiting: Vec<PathBuf>,
}

impl Chain<'_> {
  fn verdict(&mut self, path: &Path) -> bool {
    if let Some(known) = self.verdicts.get(path) {
      return *known;
    }
    let declarations = self.declarations_of(path);
    if self.visiting.iter().any(|file| file == path) {
      return false;
    }
    self.visiting.push(path.to_path_buf());
    let mut test_only = !declarations.is_empty();
    for declaration in declarations.iter() {
      test_only = test_only && (declaration.under_cfg_test || self.verdict(&declaration.file));
    }
    self.visiting.pop();
    self.verdicts.insert(path.to_path_buf(), test_only);
    test_only
  }

  /// Every top-level `mod` item in the files of `path`'s ancestor directories
  /// that loads `path`. Each file reads its items as rustc does, through
  /// module-wiring's `ModuleDir`: a `#[path]` from the file's own directory,
  /// `..` removed, every `path` in `cfg_attr`, and the children of a file
  /// loaded by `#[path]` from its own directory (#1808). How a file is loaded
  /// comes from its own declarations. An item whose path attribute cannot be
  /// read counts as a declaration of every file under its directory.
  fn declarations_of(&mut self, path: &Path) -> Rc<Vec<Declaration>> {
    if let Some(known) = self.declarations.get(path) {
      return Rc::clone(known);
    }
    let mut declarations = Vec::new();
    for dir in path.ancestors().skip(1) {
      for file in rust_files(dir) {
        let Some(source) = self.workspace.source(&file).filter(|_| file != path) else {
          continue;
        };
        let Some(ast) = source.ast() else {
          continue;
        };
        let modules: Vec<&ItemMod> = ast
          .items
          .iter()
          .filter_map(|item| match item {
            | Item::Mod(module) if module.content.is_none() => Some(module),
            | _ => None,
          })
          .collect();
        if modules.is_empty() {
          continue;
        }
        for module_dir in self.module_dirs(&source) {
          for module in &modules {
            let under_cfg_test = module.attrs.iter().any(attr_is_cfg_test);
            match module_dir.declared_files(module) {
              | Some(declared) => declarations.extend(
                declared.into_iter().filter(|(declared, _)| declared == path).map(|(_, by_name)| Declaration {
                  file: file.clone(),
                  under_cfg_test,
                  by_name,
                }),
              ),
              | None if path.starts_with(dir) => {
                declarations.push(Declaration { file: file.clone(), under_cfg_test, by_name: false })
              },
              | None => {},
            }
          }
        }
      }
      if dir.file_name().is_some_and(|name| name == "src") {
        break;
      }
    }
    let declarations = Rc::new(declarations);
    self.declarations.insert(path.to_path_buf(), Rc::clone(&declarations));
    declarations
  }

  /// Where the `mod` items of `file` read from, once for each way the file is
  /// loaded: by name, by `#[path]`, or both. A crate root and a `mod.rs` read
  /// from their own directory. A file nothing is found to load, or one on the
  /// current chain, falls back to module-wiring's guess.
  fn module_dirs(&mut self, file: &SourceFile) -> Vec<ModuleDir> {
    let path = file.path();
    let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
    let stem = path.file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
    if matches!(file.file_name(), "lib.rs" | "main.rs" | "mod.rs") {
      return vec![ModuleDir::own(dir)];
    }
    if self.visiting.iter().any(|visiting| visiting == path) {
      return vec![FileModule::of(file, self.workspace).dir];
    }
    self.visiting.push(path.to_path_buf());
    let declarations = self.declarations_of(path);
    self.visiting.pop();
    if declarations.is_empty() {
      return vec![FileModule::of(file, self.workspace).dir];
    }
    let mut dirs = Vec::new();
    if declarations.iter().any(|declaration| declaration.by_name) {
      dirs.push(ModuleDir::file(dir.clone(), stem, true));
    }
    if declarations.iter().any(|declaration| !declaration.by_name) {
      dirs.push(ModuleDir::file(dir, stem, false));
    }
    dirs
  }
}

fn rust_files(dir: &Path) -> Vec<PathBuf> {
  let mut files: Vec<PathBuf> = fs::read_dir(dir)
    .into_iter()
    .flatten()
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter(|file| file.extension().is_some_and(|extension| extension == "rs"))
    .collect();
  files.sort();
  files
}

fn attr_is_cfg_test(attr: &Attribute) -> bool {
  if !attr.path().is_ident("cfg") {
    return false;
  }
  match &attr.meta {
    | Meta::List(list) => ast::meta_arguments(list).iter().any(meta_requires_test),
    | _ => false,
  }
}

fn meta_requires_test(meta: &Meta) -> bool {
  match meta {
    | Meta::Path(path) => path.is_ident("test"),
    | Meta::List(list) if list.path.is_ident("all") => {
      let args = ast::meta_arguments(list);
      args.iter().any(meta_requires_test) && !args.iter().any(meta_allows_without_test)
    },
    | _ => false,
  }
}

fn meta_allows_without_test(meta: &Meta) -> bool {
  match meta {
    | Meta::List(list) if list.path.is_ident("not") || list.path.is_ident("any") => true,
    | Meta::List(list) => ast::meta_arguments(list).iter().any(meta_allows_without_test),
    | _ => false,
  }
}

fn is_forbidden_cfg(attr: &Attribute) -> bool {
  if !attr.path().is_ident("cfg") {
    return false;
  }
  match &attr.meta {
    | Meta::List(list) => ast::meta_arguments(list).iter().any(contains_feature_std),
    | _ => false,
  }
}

fn contains_feature_std(meta: &Meta) -> bool {
  match meta {
    | Meta::NameValue(name_value) => name_value.path.is_ident("feature") && expr_is_std(&name_value.value),
    | Meta::List(list) => contains_feature_std_list(list),
    | Meta::Path(_) => false,
  }
}

fn contains_feature_std_list(list: &MetaList) -> bool {
  if list.path.is_ident("not") {
    return false;
  }
  let args = ast::meta_arguments(list);
  if list.path.is_ident("feature") {
    args.iter().any(|item| match item {
      | Meta::Path(path) => path.is_ident("std"),
      | Meta::NameValue(name_value) => expr_is_std(&name_value.value),
      | Meta::List(inner) => contains_feature_std_list(inner),
    })
  } else {
    args.iter().any(contains_feature_std)
  }
}

fn expr_is_std(expr: &Expr) -> bool {
  matches!(expr, Expr::Lit(literal) if matches!(&literal.lit, Lit::Str(value) if value.value() == "std"))
}

fn use_tree_contains_std(item_use: &ItemUse) -> bool {
  fn tree_contains(tree: &UseTree) -> bool {
    match tree {
      | UseTree::Path(path) => path.ident == "std" || tree_contains(&path.tree),
      | UseTree::Name(name) => name.ident == "std",
      | UseTree::Group(group) => group.items.iter().any(tree_contains),
      | UseTree::Rename(rename) => rename.ident == "std",
      | UseTree::Glob(_) => false,
    }
  }
  tree_contains(&item_use.tree)
}

fn is_kernel_sync_file(path: &Path) -> bool {
  let parts: Vec<&str> = path.components().filter_map(|component| component.as_os_str().to_str()).collect();
  parts.windows(2).any(|window| window == ["kernel", "sync.rs"])
}

fn use_tree_contains_alloc_sync_arc(item_use: &ItemUse) -> bool {
  fn under_sync(tree: &UseTree) -> bool {
    match tree {
      | UseTree::Name(name) => name.ident == "Arc" || name.ident == "Weak",
      | UseTree::Rename(rename) => rename.ident == "Arc" || rename.ident == "Weak",
      | UseTree::Glob(_) => true,
      | UseTree::Group(group) => group.items.iter().any(under_sync),
      | UseTree::Path(path) => path.ident == "Arc" || path.ident == "Weak" || under_sync(&path.tree),
    }
  }
  fn under_alloc(tree: &UseTree) -> bool {
    match tree {
      | UseTree::Path(path) if path.ident == "sync" => under_sync(&path.tree),
      | UseTree::Group(group) => group.items.iter().any(under_alloc),
      | _ => false,
    }
  }
  fn walk(tree: &UseTree) -> bool {
    match tree {
      | UseTree::Path(path) if path.ident == "alloc" => under_alloc(&path.tree),
      | UseTree::Group(group) => group.items.iter().any(walk),
      | _ => false,
    }
  }
  walk(&item_use.tree)
}
