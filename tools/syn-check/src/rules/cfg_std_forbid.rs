use std::{
  collections::HashMap,
  fs,
  path::{Component, Path, PathBuf},
  rc::Rc,
};

use syn::{
  AttrStyle, Attribute, Expr, Item, ItemUse, Lit, Meta, MetaList, Token, UseTree,
  ext::IdentExt,
  punctuated::Punctuated,
  visit::{self, Visit},
};

use test_only_module_domain::test_only;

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

/// Whether every declaration that loads this file is under `#[cfg(test)]`,
/// on the declaration itself or on a file that declares it, transitively.
///
/// rustc did not compile such a file into the old lint's view unless tests were
/// built, and a `cfg(test)` inline module was exempt. The exemption is carried
/// across the file boundary here. A file nothing declares, or one that some
/// declaration also loads into the build without tests, is checked (#1780).
fn declared_only_for_tests(path: &Path, workspace: &Workspace) -> bool {
  Chain { workspace, known: HashMap::new(), visiting: Vec::new() }.verdict(path, false)
}

/// Decides whether files are built only with tests, and remembers each answer.
/// A speculative declaration asks only whether its own file is test-only through
/// the `mod` items that surely declare it, so the chain follows real `mod` items
/// only, which form no cycle in code rustc accepts.
struct Chain<'a> {
  workspace: &'a Workspace,
  known: HashMap<(PathBuf, bool), bool>,
  visiting: Vec<(PathBuf, bool)>,
}

impl Chain<'_> {
  /// Whether `path` is test-only, leaving out speculative declarations when
  /// `real_only`. A file that no `mod` item surely declares is not test-only,
  /// whatever speculative declarations say, and a cycle of `mod` items is not
  /// a test-only chain.
  fn verdict(&mut self, path: &Path, real_only: bool) -> bool {
    let key = (path.to_path_buf(), real_only);
    if let Some(known) = self.known.get(&key) {
      return *known;
    }
    if self.visiting.contains(&key) {
      return false;
    }
    let declarations: Vec<Declaration> = declarations_of(path, self.workspace)
      .into_iter()
      .filter(|declaration| !(real_only && declaration.speculative))
      .collect();
    let mut gated = Vec::with_capacity(declarations.len());
    if !declarations.iter().all(|declaration| declaration.speculative) {
      self.visiting.push(key.clone());
      for declaration in &declarations {
        gated.push(
          declaration.under_cfg_test
            || file_is_cfg_test(&declaration.file, self.workspace)
            || self.verdict(&declaration.file, real_only || declaration.speculative),
        );
      }
      self.visiting.pop();
    }
    let verdict = test_only(&gated);
    self.known.insert(key, verdict);
    verdict
  }
}

/// One item that may load a module file.
struct Declaration {
  /// The file the item is in.
  file: PathBuf,
  /// The item, or an inline module around it, is under `cfg(test)`.
  under_cfg_test: bool,
  /// The item might not declare the file: a macro call that might expand to
  /// the `mod` item, or a `mod` item read as if its file were loaded by
  /// `#[path]`, which the rule cannot tell.
  speculative: bool,
}

/// Whether the file has `#![cfg(test)]`, which removes it and every module it
/// declares from a build without tests.
fn file_is_cfg_test(path: &Path, workspace: &Workspace) -> bool {
  workspace.source(path).is_some_and(|source| source.ast().is_some_and(|ast| ast.attrs.iter().any(attr_is_cfg_test)))
}

/// Every declaration that loads the module in `path`: the declaring file, and
/// whether that declaration is under `cfg(test)`. Empty for a crate root or a
/// file nothing declares.
///
/// Declarations are resolved forward from the module files of each ancestor
/// directory, at their top level and through inline modules
/// (`mod stage { mod x; }`) and `#[path]` attributes (#1780), plus the sibling
/// test hook. A declaration is under `cfg(test)` when the `mod x;` item or any
/// inline module around it is. An inline module's `#![cfg(test)]` is in its
/// `attrs`.
fn declarations_of(path: &Path, workspace: &Workspace) -> Vec<Declaration> {
  let mut declarations: Vec<Declaration> = sibling_test_hooks(path, workspace)
    .into_iter()
    .map(|(file, under_cfg_test)| Declaration { file, under_cfg_test, speculative: false })
    .collect();
  for children in path.ancestors().skip(1) {
    for (file, scope) in module_files_with_children_in(children, workspace) {
      let Some(ast) = file.ast().filter(|_| file.path() != path) else {
        continue;
      };
      let mut found = Vec::new();
      scope.collect(&ast.items, path, false, &quiet_macros(ast), &mut found);
      declarations.extend(found.into_iter().map(|(under_cfg_test, speculative)| Declaration {
        file: file.path().to_path_buf(),
        under_cfg_test,
        speculative,
      }));
    }
    declarations.extend(path_declarations_in(children, path, workspace));
    if children.file_name().is_some_and(|name| name == "src") {
      break;
    }
  }
  declarations
}

/// The top-level `#[path]` declarations of `target` in the other files of `dir`.
/// A file loaded by name reads such a path from its own directory, so a
/// production file in `dir` can load `target` without being a module file
/// of `target`'s ancestors (#1851). Module files of those ancestors and
/// hooked test files are left out: their items are collected with their
/// scope above.
fn path_declarations_in(dir: &Path, target: &Path, workspace: &Workspace) -> Vec<Declaration> {
  let mut files: Vec<PathBuf> = fs::read_dir(dir)
    .into_iter()
    .flatten()
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter(|file| file.extension().is_some_and(|extension| extension == "rs") && file != target)
    .filter(|file| !matches!(file.file_name().and_then(|name| name.to_str()), Some("mod.rs" | "lib.rs" | "main.rs")))
    .filter(|file| !target.starts_with(file.with_extension("")))
    .filter(|file| sibling_test_hooks(file, workspace).is_empty())
    .collect();
  files.sort();
  let mut declarations = Vec::new();
  for file in files {
    let Some(source) = workspace.source(&file) else {
      continue;
    };
    let Some(ast) = source.ast() else {
      continue;
    };
    for item in &ast.items {
      if let Item::Mod(module) = item
        && module.content.is_none()
        && declared_paths(&module.attrs).iter().any(|path| lexical(&dir.join(path)) == target)
      {
        let under_cfg_test = module.attrs.iter().any(attr_is_cfg_test);
        declarations.push(Declaration { file: file.clone(), under_cfg_test, speculative: false });
      }
    }
    // The file may itself be loaded by `#[path]` and then reads its children from `dir`, and its
    // unread expansions may add a `#[path]` read from `dir` either way. Both are speculative.
    let mut found = Vec::new();
    let scope = ModuleScope { dir: dir.to_path_buf(), children: dir.to_path_buf() };
    scope.collect(&ast.items, target, false, &quiet_macros(ast), &mut found);
    declarations.extend(found.into_iter().map(|(under_cfg_test, _)| Declaration {
      file: file.clone(),
      under_cfg_test,
      speculative: true,
    }));
  }
  declarations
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
    .filter(|file| !sibling_test_hooks(file, workspace).is_empty())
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
  /// Pushes onto `found`, for every declaration of `target` among `items` or
  /// in an inline module among them, whether it is under `cfg(test)` and
  /// whether it is a macro call that might expand to it.
  fn collect(
    &self,
    items: &[Item],
    target: &Path,
    outer_cfg_test: bool,
    quiet: &[String],
    found: &mut Vec<(bool, bool)>,
  ) {
    for item in items {
      if self.may_declare(target) && expands_unseen(item, quiet) {
        found.push((outer_cfg_test || ast::item_attrs(item).iter().any(attr_is_cfg_test), true));
      }
      let Item::Mod(module) = item else {
        continue;
      };
      let under_cfg_test = outer_cfg_test || module.attrs.iter().any(attr_is_cfg_test);
      let name = module.ident.unraw().to_string();
      let path = path_attribute(&module.attrs);
      match &module.content {
        | Some((_, items)) => {
          let dir = match path {
            | Some(path) => lexical(&self.dir.join(path)),
            | None => self.children.join(name),
          };
          Self { dir: dir.clone(), children: dir }.collect(items, target, under_cfg_test, quiet, found);
        },
        | None => {
          let declares = match path {
            | Some(path) => lexical(&self.dir.join(path)) == target,
            | None => {
              self.children.join(format!("{name}.rs")) == target || self.children.join(&name).join("mod.rs") == target
            },
          } || cfg_attr_paths(&module.attrs).iter().any(|path| lexical(&self.dir.join(path)) == target);
          if declares {
            found.push((under_cfg_test, false));
          }
        },
      }
    }
  }

  /// Whether an item here whose expansion is not read could load `target`: a generated `mod`
  /// item, nested inline modules or a `#[path]` reach any file under this directory or its
  /// children's. Such an item counts as a declaration outside `cfg(test)` unless it is under it.
  fn may_declare(&self, target: &Path) -> bool {
    target.starts_with(&self.children) || target.starts_with(&self.dir)
  }
}

/// Macros that never expand to items, separated by spaces.
const QUIET_MACROS: &str = "assert assert_eq assert_ne debug_assert debug_assert_eq debug_assert_ne panic unreachable \
  todo unimplemented vec format format_args write writeln print println eprint eprintln matches dbg concat stringify \
  include_str include_bytes env option_env line column file module_path cfg compile_error thread_local macro_rules pin \
  addr_of addr_of_mut ready offset_of";

/// Attributes that do not rewrite the item they are on, separated by spaces.
const INERT_ATTRIBUTES: &str = "cfg cfg_attr derive doc allow warn deny forbid expect deprecated must_use inline cold \
  track_caller repr non_exhaustive path test ignore should_panic macro_export macro_use automatically_derived no_mangle \
  export_name link_section used target_feature global_allocator panic_handler link link_name no_link collapse_debuginfo \
  coverage instruction_set";

/// The `macro_rules!` macros of `file` whose rules never mention `mod` or
/// `include`, so their calls cannot add a module file.
fn quiet_macros(file: &syn::File) -> Vec<String> {
  fn mentions_mod(tokens: proc_macro2::TokenStream) -> bool {
    tokens.into_iter().any(|token| match token {
      | proc_macro2::TokenTree::Ident(ident) => ident == "mod" || ident == "include",
      | proc_macro2::TokenTree::Group(group) => mentions_mod(group.stream()),
      | _ => false,
    })
  }
  file
    .items
    .iter()
    .filter_map(|item| match item {
      | Item::Macro(definition) if definition.mac.path.is_ident("macro_rules") => {
        let name = definition.ident.as_ref()?.to_string();
        (!mentions_mod(definition.mac.tokens.clone())).then_some(name)
      },
      | _ => None,
    })
    .collect()
}

/// Whether `item` may add a `mod` item the rule does not read: a macro call
/// that may expand to items, an attribute macro, or a `mod` item or such a
/// call inside a body.
fn expands_unseen(item: &Item, quiet: &[String]) -> bool {
  if ast::item_attrs(item).iter().any(|attr| !attr_is_inert(attr)) {
    return true;
  }
  match item {
    | Item::Macro(call) => call.ident.is_none() && may_emit_items(&call.mac, quiet),
    | Item::Mod(_) => false,
    | _ => {
      let mut finder = UnseenItems { quiet, found: false };
      finder.visit_item(item);
      finder.found
    },
  }
}

struct UnseenItems<'a> {
  quiet: &'a [String],
  found: bool,
}

impl<'ast> Visit<'ast> for UnseenItems<'_> {
  fn visit_item_mod(&mut self, _: &'ast syn::ItemMod) {
    self.found = true;
  }

  // A macro in an expression expands inside that expression; only calls in item or statement
  // position can add a `mod` item.
  fn visit_item_macro(&mut self, call: &'ast syn::ItemMacro) {
    self.found |= call.ident.is_none() && may_emit_items(&call.mac, self.quiet);
  }

  fn visit_stmt_macro(&mut self, call: &'ast syn::StmtMacro) {
    self.found |= may_emit_items(&call.mac, self.quiet);
  }
}

fn may_emit_items(mac: &syn::Macro, quiet: &[String]) -> bool {
  let Some(name) = mac.path.segments.last().map(|segment| segment.ident.to_string()) else {
    return true;
  };
  !QUIET_MACROS.split_whitespace().any(|quiet_name| quiet_name == name) && !quiet.contains(&name)
}

fn attr_is_inert(attr: &Attribute) -> bool {
  let segments = &attr.path().segments;
  let Some(first) = segments.first().map(|segment| segment.ident.to_string()) else {
    return true;
  };
  if segments.len() > 1 {
    return matches!(first.as_str(), "rustfmt" | "clippy" | "diagnostic" | "rustdoc");
  }
  INERT_ATTRIBUTES.split_whitespace().any(|inert| inert == first)
}

/// The declarations `#[path = "<module>_test.rs"] mod tests;` in the sibling
/// `<module>.rs`. This is the form the `tests-location` rule asks for, so a
/// test file is usually declared this way and not by its own name.
fn sibling_test_hooks(path: &Path, workspace: &Workspace) -> Vec<(PathBuf, bool)> {
  let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
    return Vec::new();
  };
  let Some(module) = file_name.strip_suffix("_test.rs") else {
    return Vec::new();
  };
  let sibling = path.with_file_name(format!("{module}.rs"));
  let Some(source) = workspace.source(&sibling) else {
    return Vec::new();
  };
  let Some(ast) = source.ast() else {
    return Vec::new();
  };
  ast
    .items
    .iter()
    .filter_map(|item| match item {
      | Item::Mod(module)
        if module.content.is_none() && path_attribute(&module.attrs).as_deref() == Some(file_name) =>
      {
        Some((sibling.clone(), module.attrs.iter().any(attr_is_cfg_test)))
      },
      | _ => None,
    })
    .collect()
}

/// The plain `#[path]` of a `mod` item and the paths that `cfg_attr` may give it.
fn declared_paths(attrs: &[Attribute]) -> Vec<String> {
  path_attribute(attrs).into_iter().chain(cfg_attr_paths(attrs)).collect()
}

/// The `path = ".."` values inside `#[cfg_attr(..)]`, also through a nested
/// `cfg_attr`. The predicate is not evaluated, so each value counts as a place
/// the item may load.
fn cfg_attr_paths(attrs: &[Attribute]) -> Vec<String> {
  fn from_meta(meta: &Meta, paths: &mut Vec<String>) {
    let Meta::List(list) = meta else {
      return;
    };
    if !list.path.is_ident("cfg_attr") {
      return;
    }
    let Ok(metas) = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) else {
      return;
    };
    for meta in metas.iter().skip(1) {
      match meta {
        | Meta::NameValue(name_value) if name_value.path.is_ident("path") => {
          if let Expr::Lit(literal) = &name_value.value
            && let Lit::Str(value) = &literal.lit
          {
            paths.push(value.value());
          }
        },
        | _ => from_meta(meta, paths),
      }
    }
  }
  let mut paths = Vec::new();
  attrs.iter().for_each(|attr| from_meta(&attr.meta, &mut paths));
  paths
}

/// `path` without `.` and `..`, worked out without reading the file system. A
/// `#[path]` with `..` names this file unless a directory on the way is a
/// symbolic link.
fn lexical(path: &Path) -> PathBuf {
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
