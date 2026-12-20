// SPDX-License-Identifier: Apache-2.0
//! Resolve replay reads from Rust syntax without expanding macros or running the test.
mod reach;
mod runner;

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use serde::Deserialize;
use syn::{
  ext::IdentExt,
  punctuated::Punctuated,
  visit::{self, Visit},
  Block, Expr, ExprCall, ExprClosure, ExprLit, ExprPath, Item, ItemFn, Lit, LitStr, Local, Macro, MetaNameValue, Pat,
  ReturnType, Stmt, Token, Type, TypeParamBound, UseTree,
};
use trace_read_domain::{
  block_halts, branch_runs, builtin_macro, closure_runs, driver_read, reads, runner_call, statement_runs, Callee,
  ClosureSite, Context, MacroBinding, Observation,
};

#[derive(Deserialize)]
struct Entry {
  role:     Option<String>,
  source:   String,
  spec:     String,
  test:     String,
  mode:     String,
  manifest: Option<String>,
  fixture:  Option<String>,
  #[serde(default)]
  fixtures: Vec<String>,
}

fn file(root: &Path, name: &str, suffix: &str) -> Result<PathBuf, String> {
  let path = root.join(name);
  if !(name.starts_with("crates/") || name.starts_with("tools/"))
    || name.split('/').any(|p| matches!(p, "" | "." | ".."))
    || !name.ends_with(suffix)
    || !path.is_file()
    || !path.canonicalize().is_ok_and(|p| p.starts_with(root))
  {
    return Err(format!("invalid {suffix} path `{name}`"));
  }
  Ok(path)
}

/// What `xtask trace-read` decides for one registration.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TraceRead {
  /// The registered test reads its Quint trace or fixture.
  Reads,
  /// The registration is invalid or its test does not read the trace. The text is the reason the
  /// CLI prints after `<registration>: `.
  NotRead(String),
}

/// Decide each registration path, relative to `root`, in the given order. Fails when there is no
/// registration, so a caller cannot pass without checking one, or when `root` cannot be resolved.
pub(crate) fn decide(root: &Path, registrations: &[String]) -> Result<Vec<(String, TraceRead)>, String> {
  if registrations.is_empty() {
    return Err("no registration to check".into());
  }
  let root = root.canonicalize().map_err(|e| e.to_string())?;
  Ok(
    registrations
      .iter()
      .map(|registration| {
        let read = check_registration(&root, registration).map_or_else(TraceRead::NotRead, |()| TraceRead::Reads);
        (registration.clone(), read)
      })
      .collect(),
  )
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let [root, _, ..] = args else { return Err("usage: xtask trace-read ROOT REGISTRATION".into()) };
  let failures: Vec<String> = decide(Path::new(root), &args[1..])?
    .into_iter()
    .filter_map(|(registration, read)| match read {
      | TraceRead::Reads => None,
      | TraceRead::NotRead(reason) => Some(format!("{registration}: {reason}")),
    })
    .collect();
  if failures.is_empty() {
    Ok(())
  } else {
    Err(failures.join("\n"))
  }
}

fn check_registration(root: &Path, registration: &str) -> Result<(), String> {
  let bytes = fs::read(root.join(registration)).map_err(|e| e.to_string())?;
  let entry: Entry = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
  entry.check(root)
}

impl Entry {
  fn check(&self, root: &Path) -> Result<(), String> {
    let source = file(root, &self.source, ".rs")?;
    let spec = file(root, &self.spec, ".qnt")?;
    let name = self.test.rsplit_once("::").map_or(self.test.as_str(), |(_, name)| name);
    let code = fs::read_to_string(&source).map_err(|e| e.to_string())?;
    let syntax = syn::parse_file(&code).map_err(|e| {
      let trace = if self.mode == "fixture" { "fixture" } else { "Quint trace" };
      format!("`{name}` does not read {trace} from `{}`: cannot parse {}: {e}", self.spec, self.source)
    })?;
    let mut index = Index { negative: self.role.as_deref() == Some("negative"), ..Index::default() };
    index.collect(test_scope(&syntax.items, name)?);
    match self.mode.as_str() {
      | "fixture" => {
        let fixtures = if self.fixtures.is_empty() { self.fixture.as_slice() } else { &self.fixtures };
        if fixtures.is_empty() {
          return Err("missing fixture".into());
        }
        let base = source.parent().ok_or("missing fixture source directory")?;
        for trace in fixtures {
          let target = file(root, trace, ".json")?;
          if !index.loaded(name, Context::Fixture, base, &target) {
            return Err(format!("`{name}` does not read fixture `{trace}`"));
          }
        }
      },
      | "quint-connect" => {
        let manifest = self.manifest.as_ref().map(|p| root.join(p));
        let base = manifest
          .as_deref()
          .and_then(Path::parent)
          .or_else(|| source.ancestors().find(|dir| dir.join("Cargo.toml").is_file()))
          .unwrap_or(root);
        if !index.loaded(name, Context::Quint, base, &spec) {
          return Err(format!("`{name}` does not read Quint trace from `{}`", self.spec));
        }
      },
      | other => return Err(format!("unknown replay mode {other}")),
    }
    Ok(())
  }
}

/// Reject duplicate test names across the file, then look up unqualified
/// helpers and bindings only in the module containing that test.
fn test_scope<'a>(items: &'a [Item], name: &str) -> Result<&'a [Item], String> {
  let mut pending = vec![items];
  let mut found = None;
  while let Some(scope) = pending.pop() {
    for item in scope.iter().filter(|item| reach::compiled(reach::item_attrs(item))) {
      match item {
        | Item::Mod(m) => {
          if let Some((_, children)) = &m.content {
            pending.push(children);
          }
        },
        | Item::Fn(f) if key(&f.sig.ident) == name => {
          if found.replace((scope, f)).is_some() {
            return Err(format!("Rust function `{name}` is defined more than once"));
          }
        },
        | _ => {},
      }
    }
  }
  let test =
    |a: &syn::Attribute| a.path().segments.last().is_some_and(|s| s.ident == "test" || s.ident == "quint_test");
  found
    .filter(|(_, f)| f.attrs.iter().any(test))
    .map(|(scope, _)| scope)
    .ok_or_else(|| format!("Rust test `{name}` not found"))
}

const RUNNERS: [&str; 9] = [
  "run_test",
  "run_mbt",
  "run_mbt_with_step",
  "replay_mbt",
  "assert_rejects_mutants",
  "assert_rejects_mutants_at",
  "assert_rejects_mutants_at_with_start",
  "assert_rejects_mutants_with_start",
  "assert_rejects_run_mutants",
];

/// A name as Rust resolves it: `r#run_mbt` and `run_mbt` name the same item (#1825).
pub(super) fn key(ident: &syn::Ident) -> String {
  ident.unraw().to_string()
}

/// Where a call or `use` path leads from the test's module (#1825).
enum PathTarget {
  /// An item of the test's module under this name: a bare name, or one qualified only by `self::`.
  Module(String),
  /// A path the scan does not resolve, which never names a runner: through `super::`, straight
  /// through `crate::` to a name, or through a module or type this file defines.
  Unseen,
  /// A path through another module or crate, such as `support::run_mbt`.
  Foreign,
}

/// `defined` says whether a name is a module, type or other item this file defines where the path
/// is written, or a binding that hides one.
fn path_target(leading_colon: bool, names: &[String], defined: impl Fn(&str) -> bool) -> PathTarget {
  if leading_colon {
    return PathTarget::Foreign;
  }
  let rest: Vec<&String> = names.iter().skip_while(|n| *n == "self").collect();
  let (crate_prefixed, rest) = match rest.split_first() {
    | Some((first, tail)) if *first == "crate" => (true, tail),
    | _ => (false, &rest[..]),
  };
  match rest {
    | [name] if !crate_prefixed => PathTarget::Module((*name).clone()),
    | [] | [_] => PathTarget::Unseen,
    | [first, ..] if matches!(first.as_str(), "self" | "super" | "crate") || defined(first) => PathTarget::Unseen,
    | _ => PathTarget::Foreign,
  }
}

fn path_names(path: &syn::Path) -> Vec<String> {
  path.segments.iter().map(|s| key(&s.ident)).collect()
}

/// The module or type an item defines, which a path through it never leaves (#1825).
fn defined_item(item: &Item) -> Option<String> {
  match item {
    | Item::Mod(m) => Some(key(&m.ident)),
    | Item::Struct(s) => Some(key(&s.ident)),
    | Item::Enum(e) => Some(key(&e.ident)),
    | Item::Union(u) => Some(key(&u.ident)),
    | Item::Trait(t) => Some(key(&t.ident)),
    | Item::Type(t) => Some(key(&t.ident)),
    | _ => None,
  }
}

/// Whether a glob imports from a module or path the scan does not resolve (#1825).
fn glob_unseen(leading: bool, prefix: &[String], defined: impl Fn(&str) -> bool) -> bool {
  if leading {
    return false;
  }
  let rest: Vec<&String> = prefix.iter().skip_while(|n| *n == "self").collect();
  if rest.first().is_some_and(|first| matches!(first.as_str(), "self" | "super" | "crate")) {
    return true;
  }
  match path_target(false, prefix, |n| defined(n)) {
    | PathTarget::Module(name) => defined(&name),
    | PathTarget::Unseen => true,
    | PathTarget::Foreign => false,
  }
}

/// Adds the names a `use` imports from a path the scan does not resolve, and says whether it globs
/// a module this file defines.
fn unseen_imports(
  tree: &UseTree,
  leading: bool,
  prefix: &mut Vec<String>,
  defined: &BTreeSet<String>,
  names: &mut BTreeSet<String>,
) -> bool {
  let unseen = |prefix: &[String], last: &str| {
    let mut full = prefix.to_vec();
    full.push(last.to_owned());
    match path_target(leading, &full, |n| defined.contains(n)) {
      | PathTarget::Unseen => true,
      | PathTarget::Module(name) => defined.contains(&name),
      | PathTarget::Foreign => false,
    }
  };
  match tree {
    | UseTree::Path(path) => {
      prefix.push(key(&path.ident));
      let glob = unseen_imports(&path.tree, leading, prefix, defined, names);
      prefix.pop();
      glob
    },
    | UseTree::Name(name) => {
      if unseen(prefix, &key(&name.ident)) {
        names.insert(key(&name.ident));
      }
      false
    },
    | UseTree::Rename(rename) => {
      if unseen(prefix, &key(&rename.ident)) {
        names.insert(key(&rename.rename));
      }
      false
    },
    | UseTree::Glob(_) => glob_unseen(leading, prefix, |n| defined.contains(n)),
    | UseTree::Group(group) => {
      let mut glob = false;
      for item in &group.items {
        glob |= unseen_imports(item, leading, prefix, defined, names);
      }
      glob
    },
  }
}

fn foreign_imports(
  tree: &UseTree,
  leading: bool,
  prefix: &mut Vec<String>,
  defined: &BTreeSet<String>,
  names: &mut BTreeSet<String>,
) {
  match tree {
    | UseTree::Path(path) => {
      prefix.push(key(&path.ident));
      foreign_imports(&path.tree, leading, prefix, defined, names);
      prefix.pop();
    },
    | UseTree::Name(name) => {
      let mut full = prefix.to_vec();
      let ident = key(&name.ident);
      full.push(ident.clone());
      if matches!(path_target(leading, &full, |n| defined.contains(n)), PathTarget::Foreign) {
        names.insert(ident);
      }
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        foreign_imports(item, leading, prefix, defined, names);
      }
    },
    | UseTree::Rename(_) | UseTree::Glob(_) => {},
  }
}

/// A wrapper's lexical bindings at the statement being checked, the module and type names its
/// body defines, foreign runners its body imports and a local glob that can hide bare names
/// (#1825).
#[derive(Default)]
struct Bound {
  values:   BTreeSet<String>,
  types:    BTreeSet<String>,
  imported: BTreeSet<String>,
  glob:     bool,
}

impl Bound {
  fn add_item(&mut self, item: &Item) {
    match item {
      | Item::Fn(f) => {
        self.values.insert(key(&f.sig.ident));
      },
      | Item::Const(c) => {
        self.values.insert(key(&c.ident));
      },
      | Item::Static(s) => {
        self.values.insert(key(&s.ident));
      },
      | Item::Use(_) => {},
      | other => {
        if let Some(name) = defined_item(other) {
          self.types.insert(name.clone());
          self.values.insert(name);
        }
      },
    }
  }
}

fn pattern_names(pat: &Pat, names: &mut BTreeSet<String>) {
  struct Names<'a>(&'a mut BTreeSet<String>);
  impl Visit<'_> for Names<'_> {
    fn visit_pat_ident(&mut self, id: &syn::PatIdent) {
      self.0.insert(key(&id.ident));
      visit::visit_pat_ident(self, id);
    }
  }
  Names(names).visit_pat(pat);
}

fn unparen(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Paren(inner) => unparen(&inner.expr),
    | other => other,
  }
}

#[derive(Clone, Default)]
struct Macros {
  shadowed: BTreeSet<String>,
}

impl Macros {
  fn binding(&self, path: &syn::Path) -> MacroBinding {
    if let Some(ident) = path.get_ident() {
      return if self.shadowed.contains(&key(ident)) { MacroBinding::Local } else { MacroBinding::Builtin };
    }
    let standard =
      path.segments.first().is_some_and(|segment| matches!(key(&segment.ident).as_str(), "std" | "core" | "alloc"));
    if standard {
      MacroBinding::Builtin
    } else {
      MacroBinding::Unresolved
    }
  }

  fn extend_imports(&mut self, items: &[Item]) {
    for item in items {
      if let Item::Use(u) = item {
        if reach::compiled(&u.attrs) {
          imported_macros(&u.tree, false, &mut self.shadowed);
        }
      }
    }
  }

  fn extend_block_imports(&mut self, block: &Block) {
    for stmt in &block.stmts {
      if let Stmt::Item(Item::Use(u)) = stmt {
        if reach::compiled(&u.attrs) {
          imported_macros(&u.tree, false, &mut self.shadowed);
        }
      }
    }
  }

  fn define_macro(&mut self, item: &Item) {
    if let Item::Macro(m) = item {
      if reach::compiled(&m.attrs) && m.mac.path.is_ident("macro_rules") {
        if let Some(name) = &m.ident {
          self.shadowed.insert(key(name));
        }
      }
    }
  }

  fn define_stmt(&mut self, stmt: &Stmt) {
    if let Stmt::Item(item) = stmt {
      self.define_macro(item);
    }
  }
}

fn imported_macros(tree: &UseTree, from_std: bool, names: &mut BTreeSet<String>) {
  match tree {
    | UseTree::Path(path) => {
      let from_std = from_std || matches!(key(&path.ident).as_str(), "std" | "core" | "alloc");
      imported_macros(&path.tree, from_std, names);
    },
    | UseTree::Name(name) if !from_std => {
      names.insert(key(&name.ident));
    },
    | UseTree::Rename(rename) if !from_std => {
      names.insert(key(&rename.rename));
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        imported_macros(item, from_std, names);
      }
    },
    | _ => {},
  }
}

#[derive(Default)]
struct Index<'a> {
  negative:    bool,
  functions:   BTreeMap<String, Option<&'a ItemFn>>,
  bindings:    BTreeMap<String, Option<(&'a Expr, Option<&'a LitStr>)>>,
  /// Names a `use` renames, or imports from a path the scan does not resolve (#1825).
  renamed:     BTreeSet<String>,
  /// Names explicitly imported from a foreign module or crate (#1825).
  imported:    BTreeSet<String>,
  item_macros: BTreeMap<String, Option<Macros>>,
  /// Modules and types the test's module defines, or imports from a path the scan does not resolve.
  defined:     BTreeSet<String>,
  /// A glob imports from a module this file defines, so any bare name may be its stub.
  unseen_glob: bool,
}

fn renames(tree: &UseTree, names: &mut BTreeSet<String>) {
  match tree {
    | UseTree::Path(path) => renames(&path.tree, names),
    | UseTree::Rename(rename) => {
      names.insert(key(&rename.rename));
    },
    | UseTree::Group(group) => group.items.iter().for_each(|item| renames(item, names)),
    | UseTree::Name(_) | UseTree::Glob(_) => {},
  }
}

impl<'a> Index<'a> {
  fn collect(&mut self, items: &'a [Item]) {
    let mut macros = Macros::default();
    macros.extend_imports(items);
    let compiled = || items.iter().filter(|item| reach::compiled(reach::item_attrs(item)));
    self.defined.extend(compiled().filter_map(defined_item));
    loop {
      let before = self.defined.len();
      for item in compiled() {
        if let Item::Use(u) = item {
          let mut names = BTreeSet::new();
          self.unseen_glob |=
            unseen_imports(&u.tree, u.leading_colon.is_some(), &mut Vec::new(), &self.defined, &mut names);
          self.defined.extend(names.iter().cloned());
          self.renamed.extend(names);
        }
      }
      if self.defined.len() == before {
        break;
      }
    }
    for item in compiled() {
      if let Item::Use(u) = item {
        foreign_imports(&u.tree, u.leading_colon.is_some(), &mut Vec::new(), &self.defined, &mut self.imported);
      }
    }
    for item in compiled() {
      match item {
        | Item::Fn(f) => {
          let name = key(&f.sig.ident);
          if self.functions.contains_key(&name) {
            self.functions.insert(name.clone(), None);
            self.item_macros.insert(name, None);
          } else {
            self.functions.insert(name.clone(), Some(f));
            self.item_macros.insert(name, Some(macros.clone()));
          }
        },
        | Item::Use(u) => renames(&u.tree, &mut self.renamed),
        | Item::Const(c) => self.bind(key(&c.ident), (&c.expr, runner::string_const(c)), &macros),
        | Item::Static(s) => self.bind(key(&s.ident), (&s.expr, None), &macros),
        | _ => {},
      }
      macros.define_macro(item);
    }
  }

  fn bind(&mut self, name: String, binding: (&'a Expr, Option<&'a LitStr>), macros: &Macros) {
    if self.bindings.contains_key(&name) {
      self.bindings.insert(name.clone(), None);
      self.item_macros.insert(name, None);
    } else {
      self.bindings.insert(name.clone(), Some(binding));
      self.item_macros.insert(name, Some(macros.clone()));
    }
  }

  fn record_use(&self, tree: &UseTree, leading: bool, prefix: &mut Vec<String>, bound: &mut Bound) {
    match tree {
      | UseTree::Path(path) => {
        prefix.push(key(&path.ident));
        self.record_use(&path.tree, leading, prefix, bound);
        prefix.pop();
      },
      | UseTree::Name(name) => {
        let ident = key(&name.ident);
        let mut full = prefix.to_vec();
        full.push(ident.clone());
        let target = path_target(leading, &full, |n| self.defined.contains(n) || bound.types.contains(n));
        if matches!(target, PathTarget::Foreign) {
          bound.imported.insert(ident);
        } else {
          bound.types.insert(ident.clone());
          bound.values.insert(ident);
        }
      },
      | UseTree::Rename(rename) => {
        let alias = key(&rename.rename);
        bound.types.insert(alias.clone());
        bound.values.insert(alias);
      },
      | UseTree::Glob(_) => {
        if glob_unseen(leading, prefix, |n| self.defined.contains(n) || bound.types.contains(n)) {
          bound.glob = true;
        }
      },
      | UseTree::Group(group) => {
        for item in &group.items {
          self.record_use(item, leading, prefix, bound);
        }
      },
    }
  }

  /// A reachable top-level statement of `f`, named `name`, calls a runner other than itself: a
  /// runner of another module, or a name of this module that is itself a runner and not one
  /// already on the path from the test (#1825).
  fn forwards(&self, f: &ItemFn, name: &str, seen: &mut BTreeSet<String>) -> bool {
    let macros = self.macros_at(name);
    let mut bound = Bound::default();
    for input in &f.sig.inputs {
      if let syn::FnArg::Typed(pat_type) = input {
        pattern_names(&pat_type.pat, &mut bound.values);
      }
    }
    for stmt in &f.block.stmts {
      if let Stmt::Item(item) = stmt {
        if reach::compiled(reach::item_attrs(item)) && !matches!(item, Item::Use(_)) {
          bound.add_item(item);
        }
      }
    }
    for stmt in &f.block.stmts {
      if let Stmt::Item(Item::Use(u)) = stmt {
        if reach::compiled(&u.attrs) {
          self.record_use(&u.tree, u.leading_colon.is_some(), &mut Vec::new(), &mut bound);
        }
      }
    }
    let mut diverged = false;
    for stmt in &f.block.stmts {
      let cfg = reach::statement_cfg(stmt);
      if !statement_runs(cfg, diverged) {
        continue;
      }
      let expr = match stmt {
        | Stmt::Expr(expr, _) => Some(expr),
        | Stmt::Local(local) => local.init.as_ref().map(|init| init.expr.as_ref()),
        | _ => None,
      };
      if expr.is_some_and(|expr| self.calls_runner(expr, name, &bound, seen)) {
        return true;
      }
      if let Stmt::Local(local) = stmt {
        pattern_names(&local.pat, &mut bound.values);
      }
      diverged |= block_halts(cfg, reach::diverges(stmt, &macros));
    }
    false
  }

  fn calls_runner(&self, expr: &Expr, name: &str, bound: &Bound, seen: &mut BTreeSet<String>) -> bool {
    let expr = match unparen(expr) {
      | Expr::Try(inner) => unparen(&inner.expr),
      | other => other,
    };
    let Expr::Call(call) = expr else { return false };
    let Expr::Path(path) = call.func.as_ref() else { return false };
    let Some(last) = path.path.segments.last() else { return false };
    if !RUNNERS.iter().any(|r| key(&last.ident) == *r) {
      return false;
    }
    let names = path_names(&path.path);
    let defined = |n: &str| self.defined.contains(n) || bound.types.contains(n);
    match path_target(path.path.leading_colon.is_some(), &names, defined) {
      | PathTarget::Module(target) => {
        let qualified = names.len() > 1;
        if !qualified {
          if bound.values.contains(&target) || bound.types.contains(&target) {
            return false;
          }
          if bound.imported.contains(&target) {
            return true;
          }
          if bound.glob {
            return false;
          }
        }
        if target == name {
          return false;
        }
        runner_call(self.callee_from(&target, seen))
      },
      | PathTarget::Unseen => false,
      | PathTarget::Foreign => true,
    }
  }

  fn macros_at(&self, name: &str) -> Macros {
    self.item_macros.get(name).and_then(Option::as_ref).cloned().unwrap_or_default()
  }

  /// What a runner name refers to: the support runner, a file-level function that forwards to
  /// one, or any other definition or renamed import in the test file's module.
  fn callee(&self, name: &str) -> Callee {
    self.callee_from(name, &mut BTreeSet::new())
  }

  /// `seen` holds the names already on the forwarding path, so a cycle never reaches a runner.
  fn callee_from(&self, name: &str, seen: &mut BTreeSet<String>) -> Callee {
    if self.bindings.contains_key(name) || self.renamed.contains(name) {
      return Callee::FileLocal;
    }
    if self.imported.contains(name) {
      return Callee::Support;
    }
    match self.functions.get(name) {
      | None if self.unseen_glob || self.defined.contains(name) => Callee::FileLocal,
      | None => Callee::Support,
      | Some(Some(f)) if seen.insert(name.to_owned()) && self.forwards(f, name, seen) => Callee::Wrapper,
      | Some(_) => Callee::FileLocal,
    }
  }

  fn loaded(&self, name: &str, context: Context, base: &Path, target: &Path) -> bool {
    let Ok(target) = target.canonicalize() else { return false };
    let mut seen = BTreeSet::new();
    let mut pending = vec![(name.to_owned(), false)];
    while let Some((key, binding)) = pending.pop() {
      if !seen.insert((key.clone(), binding)) {
        continue;
      }
      let macros = self.macros_at(&key);
      let mut scan = Scan {
        context,
        base,
        target: &target,
        index: self,
        pending: &mut pending,
        locals: Vec::new(),
        macros: vec![macros],
        found: false,
      };
      if binding {
        if let Some(Some((expr, _))) = self.bindings.get(&key) {
          scan.visit_expr(expr);
        }
      } else if let Some(Some(f)) = self.functions.get(&key) {
        if key == name {
          if let Some(attr) = f.attrs.iter().find(|a| a.path().segments.last().is_some_and(|s| s.ident == "quint_test"))
          {
            return scan.driver_spec(f, attr);
          }
        }
        let mut args = Scope::default();
        args.visit_signature(&f.sig);
        scan.locals.push(args);
        scan.visit_block(&f.block);
      }
      if scan.found {
        return true;
      }
    }
    false
  }
}

#[derive(Clone)]
struct ClosureBinding {
  closure: Rc<ExprClosure>,
  scopes:  Rc<Vec<Scope>>,
  macros:  Macros,
}

#[derive(Clone, Default)]
struct Scope {
  visited:         BTreeSet<String>,
  functions:       BTreeMap<String, Option<ItemFn>>,
  /// Macro bindings visible at each local function's declaration.
  function_macros: BTreeMap<String, Option<Macros>>,
  sources:         BTreeSet<String>,
  copies:          BTreeSet<String>,
  items:           BTreeMap<String, Option<Expr>>,
  strings:         BTreeMap<String, LitStr>,
  configs:         BTreeMap<String, bool>,
  /// A `let`-bound closure with the scopes at its definition, which its captures resolve in.
  closures:        BTreeMap<String, ClosureBinding>,
  /// Modules and types the block defines, which a path through them never leaves (#1825).
  types:           BTreeSet<String>,
}

struct Scan<'a> {
  context: Context,
  base:    &'a Path,
  target:  &'a Path,
  index:   &'a Index<'a>,
  pending: &'a mut Vec<(String, bool)>,
  locals:  Vec<Scope>,
  macros:  Vec<Macros>,
  found:   bool,
}

impl Scan<'_> {
  fn macros(&self) -> &Macros {
    self.macros.last().expect("macro scope is initialized")
  }

  fn macros_mut(&mut self) -> &mut Macros {
    self.macros.last_mut().expect("macro scope is initialized")
  }

  fn driver_spec(&self, f: &ItemFn, attr: &syn::Attribute) -> bool {
    let ReturnType::Type(_, ty) = &f.sig.output else { return false };
    let Type::ImplTrait(output) = ty.as_ref() else { return false };
    let driver = output
      .bounds
      .iter()
      .any(|b| matches!(b, TypeParamBound::Trait(t) if t.path.segments.last().is_some_and(|s| s.ident == "Driver")));
    let Ok(args) = attr.parse_args_with(Punctuated::<MetaNameValue, Token![,]>::parse_terminated) else { return false };
    let mut specs = args.iter().filter(|a| a.path.is_ident("spec"));
    let Some(spec) = specs.next() else { return false };
    driver_read(self.context, driver && specs.next().is_none(), self.spec_matches(&spec.value))
  }

  fn binding(&self, name: &str) -> Option<usize> {
    self.locals.iter().rposition(|s| s.defines(name))
  }

  /// A qualified path names a runner when it leads to a runner of the test's module or out of this
  /// file. A path through a module or type the file defines, or through `super::`, does not
  /// (#1825).
  pub(super) fn resolves_runner(&self, path: &syn::Path) -> bool {
    if let Some(id) = path.get_ident() {
      return runner_call(self.index.callee(&key(id)));
    }
    let defined =
      |n: &str| self.index.defined.contains(n) || self.locals.iter().any(|s| s.defines(n) || s.types.contains(n));
    match path_target(path.leading_colon.is_some(), &path_names(path), defined) {
      | PathTarget::Module(target) => runner_call(self.index.callee(&target)),
      | PathTarget::Unseen => false,
      | PathTarget::Foreign => true,
    }
  }

  // Local items see the declarations in their block, never the caller's inner scopes.
  fn follow(&mut self, name: String, binding: bool) {
    let Some(i) = self.binding(&name) else {
      self.pending.push((name, binding));
      return;
    };
    let caller = self.locals.split_off(i + 1);
    let scope = &mut self.locals[i];
    if binding {
      if let Some(expr) = scope.items.get_mut(&name).and_then(Option::take) {
        self.visit_expr(&expr);
      }
    } else {
      let function = scope.functions.get(&name).filter(|_| scope.visited.insert(name.clone())).cloned().flatten();
      let macros = scope.function_macros.get(&name).and_then(Option::as_ref).cloned();
      if let Some(f) = function {
        let mut args = Scope::default();
        args.visit_signature(&f.sig);
        self.locals.push(args);
        self.macros.push(macros.unwrap_or_default());
        self.visit_block(&f.block);
        self.macros.pop();
        self.locals.pop();
      }
    }
    self.locals.extend(caller);
  }

  fn same_path(&self, path: &LitStr) -> bool {
    self.base.join(path.value()).canonicalize().is_ok_and(|p| p == self.target)
  }

  fn wake_tokens(&mut self, tokens: proc_macro2::TokenStream) {
    for token in tokens {
      match token {
        | proc_macro2::TokenTree::Ident(id) => self.wake(&key(&id)),
        | proc_macro2::TokenTree::Group(group) => self.wake_tokens(group.stream()),
        | _ => {},
      }
    }
  }

  /// A mention of a `let`-bound closure runs its body once, in the scopes it was defined in.
  fn wake(&mut self, name: &str) {
    let Some(i) = self.binding(name) else { return };
    if !closure_runs(ClosureSite::Bound, true) {
      return;
    }
    let Some(binding) = self.locals[i].closures.remove(name) else { return };
    let caller_macros = std::mem::replace(&mut self.macros, vec![binding.macros]);
    let caller = std::mem::replace(&mut self.locals, binding.scopes.as_ref().clone());
    self.visit_expr_closure(&binding.closure);
    self.locals = caller;
    self.macros = caller_macros;
  }
}

impl Visit<'_> for Scope {
  fn visit_pat_ident(&mut self, id: &syn::PatIdent) {
    self.bind(key(&id.ident), false, false);
    visit::visit_pat_ident(self, id);
  }

  fn visit_use_name(&mut self, n: &syn::UseName) {
    self.configs.insert(key(&n.ident), false);
  }

  fn visit_use_rename(&mut self, n: &syn::UseRename) {
    self.configs.insert(key(&n.rename), false);
  }
}

impl Scope {
  fn defines(&self, name: &str) -> bool {
    self.configs.contains_key(name) || self.items.contains_key(name) || self.functions.contains_key(name)
  }

  fn bind(&mut self, name: String, config: bool, source: bool) {
    self.copies.remove(&name);
    self.closures.remove(&name);
    if source {
      self.sources.insert(name.clone());
    } else {
      self.sources.remove(&name);
    }
    self.configs.insert(name, config);
  }

  fn block(block: &Block, macros: &Macros) -> Self {
    let mut locals = Scope::default();
    let mut macros = macros.clone();
    for stmt in block.stmts.iter().filter(|stmt| statement_runs(reach::statement_cfg(stmt), false)) {
      let (name, expr, string) = match stmt {
        | Stmt::Item(Item::Fn(f)) => {
          let name = key(&f.sig.ident);
          if locals.functions.contains_key(&name) {
            locals.functions.insert(name.clone(), None);
            locals.function_macros.insert(name, None);
          } else {
            locals.functions.insert(name.clone(), Some(f.clone()));
            locals.function_macros.insert(name, Some(macros.clone()));
          }
          continue;
        },
        | Stmt::Item(Item::Use(u)) => {
          locals.visit_item_use(u);
          continue;
        },
        | Stmt::Item(item) if defined_item(item).is_some() => {
          locals.types.extend(defined_item(item));
          continue;
        },
        | Stmt::Item(Item::Const(c)) => (&c.ident, &c.expr, runner::string_const(c)),
        | Stmt::Item(Item::Static(s)) => (&s.ident, &s.expr, None),
        | _ => {
          if let Stmt::Item(item) = stmt {
            macros.define_macro(item);
          }
          continue;
        },
      };
      let name = key(name);
      if let Some(slot) = locals.items.get_mut(&name) {
        *slot = None;
        locals.strings.remove(&name);
        continue;
      }
      locals.items.insert(name.clone(), Some(*expr.clone()));
      if let Some(path) = string {
        locals.strings.insert(name, path.clone());
      }
    }
    locals
  }
}

impl<'ast> Visit<'ast> for Scan<'_> {
  fn visit_block(&mut self, block: &'ast Block) {
    let mut macros = self.macros().clone();
    macros.extend_block_imports(block);
    // Keep block items separate from sequential let bindings at their use sites.
    self.locals.push(Scope::block(block, &macros));
    self.locals.push(Scope::default());
    self.macros.push(macros);
    let mut diverged = false;
    for stmt in &block.stmts {
      let cfg = reach::statement_cfg(stmt);
      if !statement_runs(cfg, diverged) {
        continue;
      }
      if let Stmt::Expr(Expr::Closure(_), Some(_)) = stmt {
        if !closure_runs(ClosureSite::Statement, false) {
          continue;
        }
      }
      self.visit_stmt(stmt);
      self.macros_mut().define_stmt(stmt);
      diverged |= block_halts(cfg, reach::diverges(stmt, self.macros()));
    }
    self.macros.pop();
    self.locals.pop();
    self.locals.pop();
  }

  fn visit_expr_if(&mut self, expr: &'ast syn::ExprIf) {
    let condition = reach::condition(&expr.cond, self.macros());
    self.locals.push(Scope::default());
    self.visit_expr(&expr.cond);
    if branch_runs(condition, true) {
      self.visit_block(&expr.then_branch);
    }
    self.locals.pop();
    if let Some((_, branch)) = expr.else_branch.as_ref().filter(|_| branch_runs(condition, false)) {
      self.visit_expr(branch);
    }
  }

  fn visit_expr_let(&mut self, expr: &'ast syn::ExprLet) {
    self.visit_expr(&expr.expr);
    self.visit_pat(&expr.pat);
  }

  fn visit_expr_for_loop(&mut self, expr: &'ast syn::ExprForLoop) {
    self.visit_expr(&expr.expr);
    self.locals.push(Scope::default());
    self.visit_pat(&expr.pat);
    self.visit_block(&expr.body);
    self.locals.pop();
  }

  fn visit_expr_while(&mut self, expr: &'ast syn::ExprWhile) {
    self.locals.push(Scope::default());
    self.visit_expr(&expr.cond);
    if branch_runs(reach::condition(&expr.cond, self.macros()), true) {
      self.visit_block(&expr.body);
    }
    self.locals.pop();
  }

  fn visit_expr_closure(&mut self, expr: &'ast syn::ExprClosure) {
    self.locals.push(Scope::default());
    visit::visit_expr_closure(self, expr);
    self.locals.pop();
  }

  fn visit_arm(&mut self, arm: &'ast syn::Arm) {
    if !reach::compiled(&arm.attrs) {
      return;
    }
    self.locals.push(Scope::default());
    visit::visit_arm(self, arm);
    self.locals.pop();
  }

  fn visit_pat_ident(&mut self, id: &'ast syn::PatIdent) {
    if let Some(scope) = self.locals.last_mut() {
      scope.visit_pat_ident(id);
    }
  }

  fn visit_local(&mut self, local: &'ast Local) {
    let pat = match &local.pat {
      | Pat::Type(typed) => typed.pat.as_ref(),
      | other => other,
    };
    if let Some((Expr::Closure(closure), None)) = local.init.as_ref().map(|init| (unparen(&init.expr), &init.diverge)) {
      if !closure_runs(ClosureSite::Bound, false) {
        match pat {
          | Pat::Ident(id) => {
            let scopes = Rc::new(self.locals.clone());
            let macros = self.macros().clone();
            if let Some(scope) = self.locals.last_mut() {
              scope.bind(key(&id.ident), false, false);
              scope.closures.insert(key(&id.ident), ClosureBinding {
                closure: Rc::new(closure.clone()),
                scopes,
                macros,
              });
            }
            return;
          },
          | Pat::Wild(_) => return,
          | _ => {},
        }
      }
    }
    if let Some(init) = &local.init {
      self.visit_local_init(init);
    }
    if let Pat::Ident(id @ syn::PatIdent { subpat: None, .. }) = pat {
      let matches =
        id.mutability.is_none() && local.init.as_ref().is_some_and(|init| self.config_matches_target(&init.expr));
      let name = key(&id.ident);
      let source = local.init.as_ref().is_some_and(|init| self.reads_original(&init.expr));
      if let Some(scope) = self.locals.last_mut() {
        scope.bind(name, matches, source);
      }
    } else {
      self.visit_pat(pat);
    }
  }

  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    if let Expr::Path(path) = call.func.as_ref() {
      let Some(segment) = path.path.segments.last() else { return };
      let name = key(&segment.ident);
      let runner_name = name == "named_mbt_config" || RUNNERS.contains(&name.as_str());
      if path.path.segments.len() == 1 {
        let local = self.binding(&name).is_some();
        self.follow(name.clone(), false);
        if local || runner_name && !runner_call(self.index.callee(&name)) {
          visit::visit_expr_call(self, call);
          return;
        }
      } else if runner_name && !self.resolves_runner(&path.path) {
        visit::visit_expr_call(self, call);
        return;
      }
      if name == "write" && path.path.segments.iter().rev().nth(1).is_some_and(|s| s.ident == "fs") {
        self.track_copy(call);
      }
      if name == "rejected_as_named" && call.args.len() == 5 {
        if let Some(key) = runner::ident(&call.args[4]) {
          self.follow(key, false);
        }
      }
      let observed = match name.as_str() {
        | "run_test" if call.args.len() == 2 => Some((Observation::RunTest, self.config_matches_target(&call.args[1]))),
        | "named_mbt_config" => Some((Observation::NamedConfig, self.call_config(call))),
        | "run_mbt"
        | "run_mbt_with_step"
        | "replay_mbt"
        | "assert_rejects_mutants"
        | "assert_rejects_mutants_at"
        | "assert_rejects_mutants_at_with_start"
        | "assert_rejects_mutants_with_start"
        | "assert_rejects_run_mutants" => {
          Some((Observation::Runner, call.args.iter().any(|arg| self.spec_matches(arg))))
        },
        | _ => None,
      };
      if let Some((kind, matching)) = observed {
        self.found |= reads(self.context, kind, matching);
      }
    }
    visit::visit_expr_call(self, call);
  }

  fn visit_expr_path(&mut self, path: &'ast ExprPath) {
    let Some(id) = path.path.get_ident() else { return };
    let name = key(id);
    self.wake(&name);
    if self.context == Context::Fixture {
      self.follow(name, true);
    }
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if mac.path.segments.last().is_some_and(|s| s.ident == "stringify") {
      return;
    }
    let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) else {
      // A body that is not an expression list, such as a `matches!` guard, can still call a
      // closure.
      self.wake_tokens(mac.tokens.clone());
      return;
    };
    let include = ["include_str", "include_bytes"]
      .iter()
      .any(|name| mac.path.is_ident(name) && builtin_macro(self.macros().binding(&mac.path)));
    if include {
      if let Some(Expr::Lit(ExprLit { lit: Lit::Str(path), .. })) = args.first().filter(|_| args.len() == 1) {
        self.found |= reads(self.context, Observation::Include, self.same_path(path));
      }
    } else {
      for arg in &args {
        self.visit_expr(arg);
      }
    }
  }
}

#[cfg(test)]
#[path = "trace_read_test.rs"]
mod tests;
