use std::{
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use syn::{
  AttrStyle, Attribute, Expr, Item, ItemUse, Lit, Meta, MetaList, UseTree,
  ext::IdentExt,
  visit::{self, Visit},
};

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
    if !in_scope || declared_only_for_tests(file.path(), cx.workspace) {
      return;
    }

    let check_alloc_arc = matches!(cx.layout, Layout::Ng) && !is_kernel_sync_file(file.path());
    let mut visitor =
      Visitor { findings: Vec::new(), allow_std: ast.attrs.iter().any(attr_is_cfg_test), check_alloc_arc };
    visitor.visit_file(ast);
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

/// Whether the module in this file, or one of its ancestors, is declared under
/// `#[cfg(test)]`.
///
/// rustc did not compile such a file into the old lint's view unless tests were
/// built, and a `cfg(test)` inline module was exempt. The exemption is carried
/// across the file boundary here.
fn declared_only_for_tests(path: &Path, workspace: &Workspace) -> bool {
  let mut current = path.to_path_buf();
  while let Some((declaring_file, under_cfg_test)) = declaration_of(&current, workspace) {
    if under_cfg_test || file_is_cfg_test(&declaring_file, workspace) {
      return true;
    }
    current = declaring_file;
  }
  false
}

/// Whether the file has `#![cfg(test)]`, which removes it and every module it
/// declares from a build without tests.
fn file_is_cfg_test(path: &Path, workspace: &Workspace) -> bool {
  workspace.source(path).is_some_and(|source| source.ast().is_some_and(|ast| ast.attrs.iter().any(attr_is_cfg_test)))
}

/// The file that declares the module in `path`, and whether that declaration
/// is under `cfg(test)`. `None` for a crate root or a file nothing declares.
fn declaration_of(path: &Path, workspace: &Workspace) -> Option<(PathBuf, bool)> {
  if let Some(hook) = sibling_test_hook(path, workspace) {
    return Some(hook);
  }
  declaration_in_parent(path, workspace)
    .or_else(|| declaration_in_test_file(path, workspace))
    .or_else(|| declaration_through_inline_modules(path, workspace))
}

/// The declaration of the module in `path` by a module file of an ancestor
/// directory, resolved forward from that file through its inline modules
/// (`mod stage { mod x; }`) and `#[path]` attributes (#1780).
///
/// The declaration is under `cfg(test)` when the `mod x;` item or any inline
/// module around it is. An inline module's `#![cfg(test)]` is in its `attrs`.
fn declaration_through_inline_modules(path: &Path, workspace: &Workspace) -> Option<(PathBuf, bool)> {
  for children in path.ancestors().skip(1) {
    for (file, scope) in module_files_with_children_in(children, workspace) {
      if file.path() == path {
        continue;
      }
      if let Some(under_cfg_test) = file.ast().and_then(|ast| scope.find(&ast.items, path, false)) {
        return Some((file.path().to_path_buf(), under_cfg_test));
      }
    }
    if children.file_name().is_some_and(|name| name == "src") {
      break;
    }
  }
  None
}

/// The module files whose `mod x;` items read `x` from `children`: the
/// non-mod-rs `<children>.rs`, `<children>/mod.rs`, the crate root when
/// `children` is `src`, and the `*_test.rs` files loaded by a sibling test hook.
fn module_files_with_children_in(children: &Path, workspace: &Workspace) -> Vec<(Rc<SourceFile>, ModuleScope)> {
  let own = |file: PathBuf| (file, ModuleScope { dir: children.to_path_buf(), children: children.to_path_buf() });
  let mut files = Vec::new();
  if let Some(parent) = children.parent() {
    files.push((
      children.with_extension("rs"),
      ModuleScope { dir: parent.to_path_buf(), children: children.to_path_buf() },
    ));
  }
  files.push(own(children.join("mod.rs")));
  if children.file_name().is_some_and(|name| name == "src") {
    files.extend(["lib.rs", "main.rs"].map(|root| own(children.join(root))));
  }
  let mut test_files: Vec<PathBuf> = fs::read_dir(children)
    .into_iter()
    .flatten()
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter(|file| file.to_str().is_some_and(|name| name.ends_with("_test.rs")))
    .filter(|file| sibling_test_hook(file, workspace).is_some())
    .collect();
  test_files.sort();
  files.extend(test_files.into_iter().map(own));
  files.into_iter().filter_map(|(file, scope)| Some((workspace.source(&file)?, scope))).collect()
}

/// Where a module reads the files of its `mod x;` items, as rustc does
/// (`rustc_expand::module`, mirrored by `ModuleDir` in module-wiring).
struct ModuleScope {
  /// The base of a `#[path]` on a declaration here.
  dir: PathBuf,
  /// Where `x.rs` and `x/mod.rs` are read from.
  children: PathBuf,
}

impl ModuleScope {
  /// Whether the declaration of `target` among `items`, or in an inline
  /// module among them, is under `cfg(test)`. `None` when none declares it.
  fn find(&self, items: &[Item], target: &Path, outer_cfg_test: bool) -> Option<bool> {
    items.iter().find_map(|item| {
      let Item::Mod(module) = item else {
        return None;
      };
      let under_cfg_test = outer_cfg_test || module.attrs.iter().any(attr_is_cfg_test);
      let name = module.ident.unraw().to_string();
      let path = path_attribute(&module.attrs);
      match &module.content {
        | Some((_, items)) => {
          let dir = match path {
            | Some(path) => self.dir.join(path),
            | None => self.children.join(name),
          };
          Self { dir: dir.clone(), children: dir }.find(items, target, under_cfg_test)
        },
        | None => {
          let declares = match path {
            | Some(path) => self.dir.join(path) == target,
            | None => {
              self.children.join(format!("{name}.rs")) == target || self.children.join(&name).join("mod.rs") == target
            },
          };
          declares.then_some(under_cfg_test)
        },
      }
    })
  }
}

/// The declaration of the module in `path` in its parent module file.
fn declaration_in_parent(path: &Path, workspace: &Workspace) -> Option<(PathBuf, bool)> {
  let (name, children_dir) = module_of(path)?;
  let parent = parent_module_file(&children_dir, workspace)?;
  let declaration = parent.ast()?.items.iter().find_map(|item| match item {
    | Item::Mod(module) if module.content.is_none() && module.ident == name => Some(module),
    | _ => None,
  })?;
  Some((parent.path().to_path_buf(), declaration.attrs.iter().any(attr_is_cfg_test)))
}

/// The declaration `mod <name>;` of the module in `path` in a sibling
/// `<module>_test.rs` that `<module>.rs` loads with `#[path]`.
///
/// A file loaded with `#[path]` reads the modules it declares from its own
/// directory, as a `mod.rs` does. A unit test file declares its model-based
/// tests and helpers this way, and they are built only when it is.
fn declaration_in_test_file(path: &Path, workspace: &Workspace) -> Option<(PathBuf, bool)> {
  let name = path.file_stem()?.to_str()?;
  let mut siblings: Vec<PathBuf> = fs::read_dir(path.parent()?)
    .ok()?
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter(|sibling| {
      sibling != path
        && sibling.file_name().and_then(|file| file.to_str()).is_some_and(|file| file.ends_with("_test.rs"))
    })
    .collect();
  siblings.sort();
  siblings.into_iter().find_map(|sibling| {
    sibling_test_hook(&sibling, workspace)?;
    let source = workspace.source(&sibling)?;
    let under_cfg_test = source.ast()?.items.iter().find_map(|item| match item {
      | Item::Mod(module)
        if module.content.is_none() && module.ident == name && path_attribute(&module.attrs).is_none() =>
      {
        Some(module.attrs.iter().any(attr_is_cfg_test))
      },
      | _ => None,
    })?;
    Some((sibling, under_cfg_test))
  })
}

/// The declaration `#[path = "<module>_test.rs"] mod tests;` in the sibling
/// `<module>.rs`. This is the form the `tests-location` rule asks for, so a
/// test file is usually declared this way and not by its own name.
fn sibling_test_hook(path: &Path, workspace: &Workspace) -> Option<(PathBuf, bool)> {
  let file_name = path.file_name()?.to_str()?;
  let module = file_name.strip_suffix("_test.rs")?;
  let sibling = path.with_file_name(format!("{module}.rs"));
  let source = workspace.source(&sibling)?;
  let declaration = source.ast()?.items.iter().find_map(|item| match item {
    | Item::Mod(module) if module.content.is_none() && path_attribute(&module.attrs).as_deref() == Some(file_name) => {
      Some(module)
    },
    | _ => None,
  })?;
  Some((sibling, declaration.attrs.iter().any(attr_is_cfg_test)))
}

fn path_attribute(attrs: &[Attribute]) -> Option<String> {
  attrs.iter().find_map(|attr| match &attr.meta {
    | Meta::NameValue(name_value) if name_value.path.is_ident("path") => match &name_value.value {
      | Expr::Lit(literal) => match &literal.lit {
        | Lit::Str(value) => Some(value.value()),
        | _ => None,
      },
      | _ => None,
    },
    | _ => None,
  })
}

/// The module name of a file, and the directory its parent module's children live in.
/// `None` for a crate root.
fn module_of(path: &Path) -> Option<(String, PathBuf)> {
  let dir = path.parent()?;
  match path.file_name()?.to_str()? {
    | "lib.rs" | "main.rs" => None,
    | "mod.rs" => Some((dir.file_name()?.to_str()?.to_string(), dir.parent()?.to_path_buf())),
    | _ => Some((path.file_stem()?.to_str()?.to_string(), dir.to_path_buf())),
  }
}

fn parent_module_file(children_dir: &Path, workspace: &Workspace) -> Option<Rc<SourceFile>> {
  let mut candidates = vec![children_dir.with_extension("rs"), children_dir.join("mod.rs")];
  if children_dir.file_name().is_some_and(|name| name == "src") {
    candidates.extend([children_dir.join("lib.rs"), children_dir.join("main.rs")]);
  }
  candidates.iter().find_map(|candidate| workspace.source(candidate))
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
