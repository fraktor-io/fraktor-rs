use std::{
  collections::{HashMap, HashSet},
  fs,
  path::{Path, PathBuf},
};

use module_file_domain::test_only;
use proc_macro2::{TokenStream, TokenTree};
use syn::{
  AttrStyle, Attribute, Expr, Item, ItemExternCrate, ItemMacro, ItemMod, ItemUse, Lit, Macro, Meta, MetaList, UseTree,
  visit::{self, Visit},
};

use super::module_wiring::module_dir::{ModuleDir, top_level_parts};
use crate::{
  ast, check_context::CheckContext, layout::Layout, paths, position::Position, remediation::Remediation, rule::Rule,
  sink::Sink, source_file::SourceFile, workspace::Workspace,
};

#[cfg(test)]
#[path = "cfg_std_forbid_test.rs"]
mod tests;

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
      | Layout::Ng => paths::is_ng_module_source(file.path(), "kernel", cx.workspace),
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
/// checked. When the rule cannot read a production declaration, it keeps every
/// file checked instead of exempting a file it might load (#1808).
fn declared_only_for_tests(path: &Path, workspace: &Workspace) -> bool {
  let target = workspace.canonical_key(path);
  let mut any_test_only = false;
  for src in target.ancestors().filter(|dir| dir.file_name().is_some_and(|name| name == "src")) {
    let graph = workspace.module_graph(src);
    if !graph.reaches(&target) {
      if graph.uncertain {
        return false;
      }
      continue;
    }
    if !graph.verdict(&target) {
      return false;
    }
    any_test_only = true;
  }
  any_test_only
}

/// A module file paired with how it was loaded: `true` for by-name (`mod foo;`),
/// `false` for a crate root, `mod.rs`, or `#[path]`.
type ModuleKey = (PathBuf, bool);

/// One `mod` item that loads a file.
struct Declaration {
  parent: ModuleKey,
  under_cfg_test: bool,
}

/// An item whose expansion is not read and could load module files.
struct Unseen {
  key: ModuleKey,
  under_cfg_test: bool,
}

/// A `mod` item whose path attribute cannot be read.
struct Unreadable {
  dir: PathBuf,
  key: ModuleKey,
  under_cfg_test: bool,
}

/// Queue and visited set for walking `(file, loaded_by_name)` modules.
struct WalkCtx<'a> {
  workspace: &'a Workspace,
  queue: Vec<(ModuleKey, ModuleDir)>,
  walked: HashSet<ModuleKey>,
}

/// The `mod` items of a crate, walked from its roots as rustc loads them.
pub(crate) struct ModuleGraph {
  declarations: HashMap<ModuleKey, Vec<Declaration>>,
  roots: HashSet<PathBuf>,
  unseen: Vec<Unseen>,
  unreadable: Vec<Unreadable>,
  parse_failures: Vec<ModuleKey>,
  uncertain: bool,
}

impl ModuleGraph {
  /// Walks the top-level `mod` items from the crate roots of `src`. Each file
  /// reads its items as rustc does, through module-wiring's `ModuleDir`. A
  /// file loaded both ways is walked both ways. Paths are made absolute and
  /// canonical before they are compared, so absolute and relative roots and
  /// `#[path]` values agree.
  pub(crate) fn of_src(src: &Path, workspace: &Workspace) -> Self {
    let mut graph = Self {
      declarations: HashMap::new(),
      roots: HashSet::new(),
      unseen: Vec::new(),
      unreadable: Vec::new(),
      parse_failures: Vec::new(),
      uncertain: false,
    };
    let mut ctx = WalkCtx { workspace, queue: Vec::new(), walked: HashSet::new() };
    let roots = match root_candidates(src, workspace) {
      | Some(roots) => roots,
      | None => {
        graph.uncertain = true;
        return graph;
      },
    };
    for root in roots {
      let root = workspace.canonical_key(&root);
      if workspace.source(&root).is_none() {
        if path_exists_or_unreadable(&root) {
          graph.roots.insert(root.clone());
          graph.parse_failures.push((root, false));
        }
        continue;
      }
      if graph.roots.insert(root.clone()) {
        let dir = root.parent().unwrap_or(Path::new("")).to_path_buf();
        let key = (root, false);
        ctx.walked.insert(key.clone());
        ctx.queue.push((key, ModuleDir::own(dir)));
      }
    }
    while let Some((key, module_dir)) = ctx.queue.pop() {
      graph.walk_file(key, module_dir, &mut ctx);
    }
    let mut known = HashMap::new();
    let mut visiting = Vec::new();
    graph.uncertain = graph.has_production_uncertainty(&mut known, &mut visiting);
    graph
  }

  fn walk_file(&mut self, key: ModuleKey, module_dir: ModuleDir, ctx: &mut WalkCtx<'_>) {
    let Some(source) = ctx.workspace.source(&key.0) else {
      return;
    };
    let Some(ast) = source.ast() else {
      self.parse_failures.push(key);
      return;
    };
    let file_gated = ast.attrs.iter().any(attr_is_cfg_test);
    let env = macro_env(ast);
    if ast.attrs.iter().any(|attr| !attr_is_inert(attr)) || env.redefines_quiet_builtin {
      self.unseen.push(Unseen { key: key.clone(), under_cfg_test: file_gated });
    }
    self.walk_items(&key, &module_dir, &ast.items, file_gated, &env, ctx);
  }

  fn walk_items(
    &mut self,
    key: &ModuleKey,
    module_dir: &ModuleDir,
    items: &[Item],
    outer_cfg_test: bool,
    env: &MacroEnv,
    ctx: &mut WalkCtx<'_>,
  ) {
    for item in items {
      self.walk_item(key, module_dir, item, outer_cfg_test, env, ctx);
    }
  }

  fn walk_item(
    &mut self,
    key: &ModuleKey,
    module_dir: &ModuleDir,
    item: &Item,
    outer_cfg_test: bool,
    env: &MacroEnv,
    ctx: &mut WalkCtx<'_>,
  ) {
    let under_cfg_test = outer_cfg_test || ast::item_attrs(item).iter().any(attr_is_cfg_test);
    if let Item::Mod(module) = item {
      if module.attrs.iter().any(|attr| !attr_is_inert(attr)) {
        self.unseen.push(Unseen { key: key.clone(), under_cfg_test });
      }
      if let Some((_, items)) = &module.content {
        let Some(child_dirs) = module_dir.inline_children(module) else {
          let dir = key.0.parent().unwrap_or(Path::new("")).to_path_buf();
          self.unreadable.push(Unreadable { dir, key: key.clone(), under_cfg_test });
          return;
        };
        for child_dir in child_dirs {
          self.walk_items(key, &child_dir, items, under_cfg_test, env, ctx);
        }
        return;
      }
      let Some(declared) = module_dir.declared_files(module) else {
        let dir = key.0.parent().unwrap_or(Path::new("")).to_path_buf();
        self.unreadable.push(Unreadable { dir, key: key.clone(), under_cfg_test });
        return;
      };
      for (child, by_name) in declared {
        let child = ctx.workspace.canonical_key(&child);
        let child_key = (child.clone(), by_name);
        let loaded = ctx.workspace.source(&child).is_some();
        if !loaded && !path_exists_or_unreadable(&child) {
          continue;
        }
        self
          .declarations
          .entry(child_key.clone())
          .or_default()
          .push(Declaration { parent: key.clone(), under_cfg_test });
        if !loaded {
          self.parse_failures.push(child_key);
        } else if ctx.walked.insert(child_key.clone()) {
          let dir = child.parent().unwrap_or(Path::new("")).to_path_buf();
          let stem = child.file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
          let child_dir = if stem == "mod" { ModuleDir::own(dir) } else { ModuleDir::file(dir, stem, by_name) };
          ctx.queue.push((child_key, child_dir));
        }
      }
    } else if item_may_expand_to_module(item, env) {
      self.unseen.push(Unseen { key: key.clone(), under_cfg_test });
    }
  }

  /// Whether this graph's roots or declarations reach `path`.
  pub(crate) fn reaches(&self, path: &Path) -> bool {
    self.roots.contains(path)
      || self.declarations.contains_key(&(path.to_path_buf(), true))
      || self.declarations.contains_key(&(path.to_path_buf(), false))
  }

  /// Whether `path` is test-only across all ways it is loaded (by name and by `#[path]`).
  /// If the rule could not read a production declaration, every file stays checked.
  pub(crate) fn verdict(&self, path: &Path) -> bool {
    if self.uncertain {
      return false;
    }
    let mut known = HashMap::new();
    let mut visiting = Vec::new();
    let mut gated: Vec<bool> = Vec::new();
    for by_name in [true, false] {
      let key = (path.to_path_buf(), by_name);
      for declaration in self.declarations.get(&key).into_iter().flatten() {
        gated.push(declaration.under_cfg_test || self.real_verdict(&declaration.parent, &mut known, &mut visiting));
      }
    }
    gated.extend(self.unreadable.iter().filter(|unreadable| path.starts_with(&unreadable.dir)).map(|_| false));
    test_only(self.roots.contains(path), &gated)
  }

  /// `known` remembers each answer, and `visiting` holds the `(file, by_name)`
  /// modules on the current chain: a cycle of `mod` items is not a test-only
  /// chain. This ignores unread expansions, which the caller checks separately.
  fn real_verdict(&self, key: &ModuleKey, known: &mut HashMap<ModuleKey, bool>, visiting: &mut Vec<ModuleKey>) -> bool {
    if let Some(known) = known.get(key) {
      return *known;
    }
    if visiting.iter().any(|item| item == key) {
      return false;
    }
    visiting.push(key.clone());
    let mut gated: Vec<bool> = Vec::new();
    for declaration in self.declarations.get(key).into_iter().flatten() {
      gated.push(declaration.under_cfg_test || self.real_verdict(&declaration.parent, known, visiting));
    }
    gated.extend(self.unreadable.iter().filter(|unreadable| key.0.starts_with(&unreadable.dir)).map(|_| false));
    visiting.pop();
    let verdict = test_only(self.roots.contains(&key.0), &gated);
    known.insert(key.clone(), verdict);
    verdict
  }

  fn has_production_uncertainty(&self, known: &mut HashMap<ModuleKey, bool>, visiting: &mut Vec<ModuleKey>) -> bool {
    self.unseen.iter().any(|u| !u.under_cfg_test && !self.real_verdict(&u.key, known, visiting))
      || self.unreadable.iter().any(|u| !u.under_cfg_test && !self.real_verdict(&u.key, known, visiting))
      || self.parse_failures.iter().any(|key| !self.real_verdict(key, known, visiting))
  }
}

/// The build roots (`lib`, `bin`, and `build.rs` / `custom-build`) of the crate
/// under `src`. When `Cargo.toml` is present, asks Cargo via `CargoTargets` so
/// `lib.path`, inline `bin` tables, custom `build`, and auto-discovery match
/// Cargo exactly; returns `None` (fail closed) if `Cargo.toml` cannot be read.
fn root_candidates(src: &Path, workspace: &Workspace) -> Option<Vec<PathBuf>> {
  if let Some(crate_dir) = src.parent()
    && path_exists_or_unreadable(&crate_dir.join("Cargo.toml"))
  {
    let mut roots = workspace.cargo_targets(crate_dir).as_ref().as_ref().ok()?.crate_roots(crate_dir);
    roots.sort();
    roots.dedup();
    return Some(roots);
  }
  let mut roots = vec![src.join("lib.rs"), src.join("main.rs")];
  for path in fs::read_dir(src.join("bin")).into_iter().flatten().flatten().map(|e| e.path()) {
    if path.is_file() && path.extension().is_some_and(|ext| ext == "rs") {
      roots.push(path);
    } else if path.is_dir() {
      roots.push(path.join("main.rs"));
    }
  }
  if let Some(build) = src.parent().map(|d| d.join("build.rs")).filter(|p| p.is_file()) {
    roots.push(build);
  }
  roots.sort();
  roots.dedup();
  Some(roots)
}

fn path_exists_or_unreadable(path: &Path) -> bool {
  fs::metadata(path).map_or_else(|err| err.kind() != std::io::ErrorKind::NotFound, |_| true)
}

/// Macros that never expand to items, separated by spaces.
const QUIET_MACROS: &str = "assert assert_eq assert_ne debug_assert debug_assert_eq debug_assert_ne panic unreachable \
  todo unimplemented vec format format_args write writeln print println eprint eprintln matches dbg concat stringify \
  include_str include_bytes env option_env line column file module_path cfg compile_error thread_local macro_rules pin \
  addr_of addr_of_mut ready offset_of";

/// Workspace-exported item macros that never expand to `mod` declarations when
/// invoked unqualified at item position (the single form permitted by
/// `inline-qualified-path`).
const QUIET_ITEM_MACROS: &str = "library_extension";

/// Attributes that do not rewrite the item they are on, separated by spaces.
/// `macro_use` is intentionally excluded so cross-file macro imports fail closed.
const INERT_ATTRIBUTES: &str = "cfg cfg_attr derive doc allow warn deny forbid expect deprecated must_use inline cold \
  track_caller repr non_exhaustive path test ignore should_panic macro_export automatically_derived no_mangle \
  export_name link_section used target_feature global_allocator panic_handler link link_name no_link collapse_debuginfo \
  coverage instruction_set unsafe default no_std no_main feature recursion_limit type_length_limit windows_subsystem \
  crate_name crate_type distributed_slice";

struct MacroEnv {
  quiet_local: HashSet<String>,
  unsafe_local_defs: HashSet<String>,
  shadowed: HashSet<String>,
  has_uncertain_import: bool,
  redefines_quiet_builtin: bool,
}

impl MacroEnv {
  fn is_quiet_unqualified(&self, name: &str) -> bool {
    !self.has_uncertain_import
      && !self.shadowed.contains(name)
      && (is_builtin_quiet(name) || self.quiet_local.contains(name))
  }
}

fn is_std_root_name(name: &str) -> bool {
  matches!(name, "core" | "std" | "alloc")
}

/// Collects `macro_rules!` definitions, `use` bindings, glob imports, and
/// `core`/`std`/`alloc` aliases across `file` (including inside inline modules
/// and function bodies) so redefined or shadowed macros are never treated as quiet.
fn macro_env(file: &syn::File) -> MacroEnv {
  struct Collector {
    defs: Vec<(String, TokenStream)>,
    shadowed: HashSet<String>,
    has_uncertain_import: bool,
  }
  impl<'ast> Visit<'ast> for Collector {
    fn visit_item_macro(&mut self, definition: &'ast ItemMacro) {
      if definition.mac.path.is_ident("macro_rules")
        && let Some(ident) = &definition.ident
      {
        self.defs.push((unraw_ident(ident), definition.mac.tokens.clone()));
      }
      visit::visit_item_macro(self, definition);
    }

    fn visit_item_use(&mut self, item_use: &'ast ItemUse) {
      collect_use_bindings(&item_use.tree, 0, false, &mut self.shadowed, &mut self.has_uncertain_import);
      visit::visit_item_use(self, item_use);
    }

    fn visit_item_extern_crate(&mut self, item: &'ast ItemExternCrate) {
      if item.rename.as_ref().is_some_and(|(_, alias)| is_std_root_name(&alias.to_string())) {
        self.has_uncertain_import = true;
      }
      visit::visit_item_extern_crate(self, item);
    }

    fn visit_item_mod(&mut self, module: &'ast ItemMod) {
      self.has_uncertain_import |= is_std_root_name(&module.ident.to_string());
      visit::visit_item_mod(self, module);
    }
  }
  let mut collector = Collector { defs: Vec::new(), shadowed: HashSet::new(), has_uncertain_import: false };
  collector.visit_file(file);
  let mut all_shadowed = collector.shadowed.clone();
  all_shadowed.extend(collector.defs.iter().map(|(name, _)| name.clone()));
  let check_env = MacroEnv {
    quiet_local: HashSet::new(),
    unsafe_local_defs: HashSet::new(),
    shadowed: all_shadowed,
    has_uncertain_import: collector.has_uncertain_import,
    redefines_quiet_builtin: false,
  };
  let (mut safe, mut unsafe_local_defs, mut redefines_quiet_builtin) = (HashSet::new(), HashSet::new(), false);
  for (name, tokens) in collector.defs {
    if tokens_may_expand_to_module(tokens, &check_env) {
      redefines_quiet_builtin |= is_builtin_quiet(&name);
      unsafe_local_defs.insert(name.clone());
      collector.shadowed.insert(name);
    } else {
      safe.insert(name);
    }
  }
  let quiet_local = safe.into_iter().filter(|name| !collector.shadowed.contains(name)).collect();
  MacroEnv {
    quiet_local,
    unsafe_local_defs,
    shadowed: collector.shadowed,
    has_uncertain_import: collector.has_uncertain_import,
    redefines_quiet_builtin,
  }
}

fn collect_use_bindings(
  tree: &UseTree,
  depth: usize,
  std_root: bool,
  names: &mut HashSet<String>,
  uncertain: &mut bool,
) {
  match tree {
    | UseTree::Path(path) => {
      let next = if depth == 0 { is_std_root_name(&path.ident.to_string()) } else { std_root };
      collect_use_bindings(&path.tree, depth + 1, next, names, uncertain);
    },
    | UseTree::Name(name) => {
      let ident = name.ident.to_string();
      *uncertain |= depth > 0 && is_std_root_name(&ident);
      if !(std_root && is_builtin_quiet(&ident)) {
        names.insert(ident);
      }
    },
    | UseTree::Rename(rename) => {
      let ident = rename.rename.to_string();
      *uncertain |= is_std_root_name(&ident);
      names.insert(ident);
    },
    | UseTree::Group(group) => {
      group.items.iter().for_each(|i| collect_use_bindings(i, depth, std_root, names, uncertain))
    },
    | UseTree::Glob(_) => *uncertain = true,
  }
}

fn is_builtin_quiet(name: &str) -> bool {
  QUIET_MACROS.split_whitespace().any(|quiet_name| quiet_name == name)
}

fn unraw_ident(ident: &syn::Ident) -> String {
  let raw = ident.to_string();
  raw.strip_prefix("r#").unwrap_or(&raw).to_string()
}

fn is_quiet_item_macro_name(name: &str) -> bool {
  QUIET_ITEM_MACROS.split_whitespace().any(|quiet_name| quiet_name == name)
}

fn is_quiet_item_macro(mac: &syn::Macro, env: &MacroEnv) -> bool {
  if tokens_may_expand_to_module(mac.tokens.clone(), env) {
    return false;
  }
  let segments = &mac.path.segments;
  if mac.path.leading_colon.is_some() || segments.len() != 1 {
    return false;
  }
  let name = unraw_ident(&segments[0].ident);
  is_quiet_item_macro_name(&name) && !env.unsafe_local_defs.contains(&name)
}

/// Whether `tokens` mention `mod` or `include`, contain an attribute `#[...]`,
/// or invoke a macro not known to be quiet in `env`.
fn tokens_may_expand_to_module(tokens: TokenStream, env: &MacroEnv) -> bool {
  let trees: Vec<TokenTree> = tokens.into_iter().collect();
  for (index, tree) in trees.iter().enumerate() {
    match tree {
      | TokenTree::Ident(ident) if ident == "mod" || ident == "include" => return true,
      | TokenTree::Punct(p) if p.as_char() == '#' => {
        if matches!(trees.get(index + 1), Some(TokenTree::Group(g)) if g.delimiter() == proc_macro2::Delimiter::Bracket)
        {
          return true;
        }
      },
      | TokenTree::Punct(p) if p.as_char() == '!' => {
        if matches!(trees.get(index + 1), Some(TokenTree::Group(_)))
          && let Some(TokenTree::Ident(ident)) = index.checked_sub(1).map(|i| &trees[i])
          && !token_macro_is_quiet(&trees, index, &ident.to_string(), env)
        {
          return true;
        }
      },
      | TokenTree::Group(group) if tokens_may_expand_to_module(group.stream(), env) => return true,
      | _ => {},
    }
  }
  false
}

fn token_macro_is_quiet(trees: &[TokenTree], bang: usize, name: &str, env: &MacroEnv) -> bool {
  if matches!(name, "if" | "while" | "match" | "return" | "else" | "in" | "as") {
    return true;
  }
  let is_qual = bang >= 3
    && matches!((&trees[bang - 3], &trees[bang - 2]), (TokenTree::Punct(a), TokenTree::Punct(b)) if a.as_char() == ':' && b.as_char() == ':');
  if !is_qual {
    return env.is_quiet_unqualified(name);
  }
  !env.has_uncertain_import
    && is_builtin_quiet(name)
    && bang >= 4
    && matches!(&trees[bang - 4], TokenTree::Ident(r) if is_std_root_name(&r.to_string()))
    && (bang < 5 || !matches!(&trees[bang - 5], TokenTree::Punct(p) if p.as_char() == ':'))
}

/// Whether an item may add a `mod` item this rule does not read: a macro call
/// that may expand to items, an attribute macro, or such an item inside a body.
fn item_may_expand_to_module(item: &Item, env: &MacroEnv) -> bool {
  if ast::item_attrs(item).iter().any(|attr| !attr_is_inert(attr)) {
    return true;
  }
  match item {
    | Item::Macro(call) => {
      call.ident.is_none() && !is_quiet_item_macro(&call.mac, env) && may_emit_items(&call.mac, env)
    },
    | Item::Mod(module) => module.content.is_some(),
    | _ => {
      let mut finder = UnseenItems { env, found: false };
      finder.visit_item(item);
      finder.found
    },
  }
}

struct UnseenItems<'a> {
  env: &'a MacroEnv,
  found: bool,
}

impl<'ast> Visit<'ast> for UnseenItems<'_> {
  fn visit_item_mod(&mut self, _: &'ast syn::ItemMod) {
    self.found = true;
  }

  fn visit_attribute(&mut self, attr: &'ast Attribute) {
    if !attr_is_inert(attr) {
      self.found = true;
    }
  }

  fn visit_item_macro(&mut self, call: &'ast ItemMacro) {
    for attr in &call.attrs {
      self.visit_attribute(attr);
    }
    if call.ident.is_none() {
      self.found |= may_emit_items(&call.mac, self.env);
    }
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    self.found |= may_emit_items(mac, self.env);
  }
}

fn may_emit_items(mac: &syn::Macro, env: &MacroEnv) -> bool {
  if env.has_uncertain_import || tokens_may_expand_to_module(mac.tokens.clone(), env) {
    return true;
  }
  let segments = &mac.path.segments;
  match segments.len() {
    | 1 if mac.path.leading_colon.is_none() => !env.is_quiet_unqualified(&segments[0].ident.to_string()),
    | 2 => {
      let prefix = segments[0].ident.to_string();
      let name = segments[1].ident.to_string();
      !(is_std_root_name(&prefix) && is_builtin_quiet(&name))
    },
    | _ => true,
  }
}

fn attr_is_inert(attr: &Attribute) -> bool {
  meta_is_inert(&attr.meta)
}

fn meta_is_inert(meta: &Meta) -> bool {
  if meta.path().is_ident("cfg_attr") {
    let Meta::List(list) = meta else {
      return false;
    };
    return top_level_parts(&list.tokens)
      .into_iter()
      .skip(1)
      .all(|tokens| syn::parse2::<Meta>(tokens).is_ok_and(|inner| meta_is_inert(&inner)));
  }
  path_is_inert(meta.path())
}

fn path_is_inert(path: &syn::Path) -> bool {
  let segments = &path.segments;
  let Some(first) = segments.first().map(|segment| segment.ident.to_string()) else {
    return true;
  };
  if segments.len() > 1 {
    return matches!(first.as_str(), "rustfmt" | "clippy" | "diagnostic" | "rustdoc");
  }
  INERT_ATTRIBUTES.split_whitespace().any(|inert| inert == first)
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
