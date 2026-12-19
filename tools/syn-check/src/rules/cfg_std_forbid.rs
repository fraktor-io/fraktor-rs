use std::{
  collections::{HashMap, HashSet},
  path::{Path, PathBuf},
};

use syn::{
  AttrStyle, Attribute, Expr, Item, ItemUse, Lit, Meta, MetaList, UseTree,
  visit::{self, Visit},
};

use module_file_domain::test_only;

use super::module_wiring::module_dir::{ModuleDir, lexical};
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
/// across the file boundary here. A crate root and a file nothing declares are
/// checked. Paths are compared after `.` and `..` are removed, so the verdict
/// does not depend on how the checked root was written.
fn declared_only_for_tests(path: &Path, workspace: &Workspace) -> bool {
  let target = lexical(path);
  ModuleGraph::of(&target, workspace).verdict(&target, &mut HashMap::new(), &mut Vec::new())
}

/// One `mod` item that loads a file.
struct Declaration {
  /// The file the item is in.
  file: PathBuf,
  /// The item is under `cfg(test)`.
  under_cfg_test: bool,
}

/// The `mod` items of a crate, walked from its roots as rustc loads them.
struct ModuleGraph {
  /// The items that load each file.
  declarations: HashMap<PathBuf, Vec<Declaration>>,
  /// The directories of items whose path attribute cannot be read, with the
  /// file each item is in. Such an item may load any file under the directory,
  /// in every build.
  unreadable: Vec<(PathBuf, PathBuf)>,
}

impl ModuleGraph {
  /// Walks the top-level `mod` items from `src/lib.rs` and `src/main.rs` of
  /// the crate of `path`. Each file reads its items as rustc does, through
  /// module-wiring's `ModuleDir`: a `#[path]` from the file's own directory
  /// with `..` removed, every `path` in `cfg_attr`, and the children of a file
  /// from the directory named after it when it is loaded by name and from its
  /// own directory otherwise (#1808). A file loaded both ways is walked both
  /// ways.
  fn of(path: &Path, workspace: &Workspace) -> Self {
    let mut graph = Self { declarations: HashMap::new(), unreadable: Vec::new() };
    let Some(src) = path.ancestors().find(|dir| dir.file_name().is_some_and(|name| name == "src")) else {
      return graph;
    };
    let mut queue: Vec<(PathBuf, ModuleDir)> = ["lib.rs", "main.rs"]
      .iter()
      .map(|root| (src.join(root), ModuleDir::own(src.to_path_buf())))
      .filter(|(root, _)| workspace.source(root).is_some())
      .collect();
    let mut walked = HashSet::new();
    while let Some((file, module_dir)) = queue.pop() {
      let Some(source) = workspace.source(&file) else {
        continue;
      };
      let Some(ast) = source.ast() else {
        continue;
      };
      for item in &ast.items {
        let Item::Mod(module) = item else {
          continue;
        };
        if module.content.is_some() {
          continue;
        }
        let under_cfg_test = module.attrs.iter().any(attr_is_cfg_test);
        let Some(declared) = module_dir.declared_files(module) else {
          graph.unreadable.push((file.parent().unwrap_or(Path::new("")).to_path_buf(), file.clone()));
          continue;
        };
        for (child, by_name) in declared {
          if workspace.source(&child).is_none() {
            continue;
          }
          graph.declarations.entry(child.clone()).or_default().push(Declaration { file: file.clone(), under_cfg_test });
          if walked.insert((child.clone(), by_name)) {
            let dir = child.parent().unwrap_or(Path::new("")).to_path_buf();
            let stem = child.file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
            let child_dir = if stem == "mod" { ModuleDir::own(dir) } else { ModuleDir::file(dir, stem, by_name) };
            queue.push((child, child_dir));
          }
        }
      }
    }
    graph
  }

  /// `known` remembers each answer, and `visiting` holds the files on the
  /// current chain: a cycle of `mod` items is not a test-only chain.
  fn verdict(&self, path: &Path, known: &mut HashMap<PathBuf, bool>, visiting: &mut Vec<PathBuf>) -> bool {
    if let Some(known) = known.get(path) {
      return *known;
    }
    if visiting.iter().any(|file| file == path) {
      return false;
    }
    visiting.push(path.to_path_buf());
    let mut gated: Vec<bool> = Vec::new();
    for declaration in self.declarations.get(path).into_iter().flatten() {
      gated.push(declaration.under_cfg_test || self.verdict(&declaration.file, known, visiting));
    }
    gated.extend(self.unreadable.iter().filter(|(dir, _)| path.starts_with(dir)).map(|_| false));
    visiting.pop();
    let verdict = test_only(is_crate_root(path), &gated);
    known.insert(path.to_path_buf(), verdict);
    verdict
  }
}

/// Whether `path` is a crate root: `lib.rs` or `main.rs` directly in `src`.
/// Cargo builds it whatever declares it.
fn is_crate_root(path: &Path) -> bool {
  let in_src = path.parent().and_then(Path::file_name).is_some_and(|dir| dir == "src");
  in_src && path.file_name().is_some_and(|name| name == "lib.rs" || name == "main.rs")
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
