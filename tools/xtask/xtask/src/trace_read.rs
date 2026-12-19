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
  punctuated::Punctuated,
  visit::{self, Visit},
  BinOp, Block, Expr, ExprBinary, ExprCall, ExprClosure, ExprLit, ExprMatch, ExprPath, FnArg, Item, ItemFn, Lit,
  LitStr, Local, Macro, MetaNameValue, Pat, PatIdent, ReturnType, Signature, Stmt, Token, Type, TypeParamBound,
  UseTree,
};
use trace_read_domain::{
  block_halts, branch_runs, builtin_macro, cfg_all, cfg_any, cfg_not, closure_runs, driver_read, imported_run,
  parameter_spec, reads, runner_call, statement_runs, Callee, ClosureSite, Condition, Context, MacroBinding,
  Observation,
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

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let [root, _, ..] = args else { return Err("usage: xtask trace-read ROOT REGISTRATION".into()) };
  let root = Path::new(root).canonicalize().map_err(|e| e.to_string())?;
  let mut failures = Vec::new();
  for registration in &args[1..] {
    if let Err(error) = check_registration(&root, registration) {
      failures.push(format!("{registration}: {error}"));
    }
  }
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
    let negative = self.role.as_deref() == Some("negative");
    let scope = test_scope(&syntax.items, name)?;
    let mut index = Index { negative, ..Index::default() };
    index.collect(scope);
    let mut strict = Index { negative, strict: true, ..Index::default() };
    strict.collect(scope);
    match self.mode.as_str() {
      | "fixture" => {
        let fixtures = if self.fixtures.is_empty() { self.fixture.as_slice() } else { &self.fixtures };
        if fixtures.is_empty() {
          return Err("missing fixture".into());
        }
        let base = source.parent().ok_or("missing fixture source directory")?;
        for trace in fixtures {
          let target = file(root, trace, ".json")?;
          if !index.loaded(&strict, name, Context::Fixture, base, &target) {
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
        if !index.loaded(&strict, name, Context::Quint, base, &spec) {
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
        | Item::Fn(f) if f.sig.ident == name => {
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

/// A reachable top-level statement of `f`, named `name`, calls a runner other than itself.
fn forwards(f: &ItemFn, name: &str, macros: &Macros) -> bool {
  let calls_runner = |expr: &Expr| {
    let expr = match unparen(expr) {
      | Expr::Try(inner) => unparen(&inner.expr),
      | other => other,
    };
    let Expr::Call(call) = expr else { return false };
    let Expr::Path(path) = call.func.as_ref() else { return false };
    path.path.segments.last().is_some_and(|last| {
      RUNNERS.iter().any(|r| last.ident == r) && (path.path.segments.len() > 1 || last.ident != name)
    })
  };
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
    if expr.is_some_and(calls_runner) {
      return true;
    }
    diverged |= block_halts(cfg, reach::diverges(stmt, macros));
  }
  false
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
      return if self.shadowed.contains(&ident.to_string()) { MacroBinding::Local } else { MacroBinding::Builtin };
    }
    let standard = path
      .segments
      .first()
      .is_some_and(|segment| matches!(segment.ident.to_string().as_str(), "std" | "core" | "alloc"));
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
          self.shadowed.insert(name.to_string());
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
      let from_std = from_std || matches!(path.ident.to_string().as_str(), "std" | "core" | "alloc");
      imported_macros(&path.tree, from_std, names);
    },
    | UseTree::Name(name) if !from_std => {
      names.insert(name.ident.to_string());
    },
    | UseTree::Rename(rename) if !from_std => {
      names.insert(rename.rename.to_string());
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        imported_macros(item, from_std, names);
      }
    },
    | _ => {},
  }
}

/// Whether a pattern takes a scrutinee whose value is the literal `known`.
fn arm_takes(pat: &Pat, known: Condition) -> Condition {
  match pat {
    | Pat::Wild(_) => Condition::Always,
    // A bare name binds a bool literal, but against any other scrutinee it may name a constant or a unit
    // variant such as `None`.
    | Pat::Ident(syn::PatIdent { subpat: None, .. }) if known != Condition::Unknown => Condition::Always,
    | Pat::Lit(ExprLit { lit: Lit::Bool(value), .. }) => {
      if value.value {
        known
      } else {
        cfg_not(known)
      }
    },
    | Pat::Paren(inner) => arm_takes(&inner.pat, known),
    | Pat::Reference(inner) => arm_takes(&inner.pat, known),
    // A tuple pattern takes every value when each element does; an element's value is never known.
    | Pat::Tuple(tuple) => {
      tuple.elems.iter().fold(Condition::Always, |acc, p| cfg_all(acc, arm_takes(p, Condition::Unknown)))
    },
    | Pat::Or(or) => or.cases.iter().fold(Condition::Never, |acc, case| cfg_any(acc, arm_takes(case, known))),
    | _ => Condition::Unknown,
  }
}

#[derive(Default)]
struct Index<'a> {
  negative:       bool,
  /// An item whose `cfg` is not known true names nothing, like a name defined twice. The imported
  /// route scans this index (#1435).
  strict:         bool,
  functions:      BTreeMap<String, Option<&'a ItemFn>>,
  bindings:       BTreeMap<String, Option<(&'a Expr, Option<&'a LitStr>)>>,
  renamed:        BTreeSet<String>,
  item_macros:    BTreeMap<String, Option<Macros>>,
  runner_configs: BTreeSet<String>,
  run_test:       bool,
}

fn runner_imports(tree: &UseTree, prefix: &[&str], index: &mut Index<'_>) {
  match tree {
    | UseTree::Path(path) if prefix.first().is_some_and(|part| path.ident == *part) => {
      runner_imports(&path.tree, &prefix[1..], index);
    },
    | UseTree::Group(group) => group.items.iter().for_each(|item| runner_imports(item, prefix, index)),
    | UseTree::Name(name) if prefix.is_empty() && name.ident == "run_test" => index.run_test = true,
    | UseTree::Name(name) if prefix.is_empty() && name.ident == "Config" => {
      index.runner_configs.insert(name.ident.to_string());
    },
    | UseTree::Rename(rename) if prefix.is_empty() && rename.ident == "Config" => {
      index.runner_configs.insert(rename.rename.to_string());
    },
    | _ => {},
  }
}

/// Macros that expand to an expression or a statement without bringing a name into the block.
const EXPRESSION_MACROS: [&str; 20] = [
  "assert",
  "assert_eq",
  "assert_ne",
  "debug_assert",
  "debug_assert_eq",
  "debug_assert_ne",
  "print",
  "println",
  "eprint",
  "eprintln",
  "write",
  "writeln",
  "format",
  "panic",
  "unreachable",
  "todo",
  "unimplemented",
  "dbg",
  "vec",
  "matches",
];

/// The statements whose effect on the block's names the scan reads. Any other statement, such as a
/// call of a macro that may expand to a `use`, an `extern crate` or a foreign block, may bring a
/// name into the block (#1435).
fn readable(stmt: &Stmt, macros: &Macros) -> bool {
  match stmt {
    | Stmt::Local(_) | Stmt::Expr(..) => true,
    | Stmt::Macro(m) => {
      m.mac.path.segments.last().is_some_and(|s| EXPRESSION_MACROS.iter().any(|name| s.ident == name))
        && builtin_macro(macros.binding(&m.mac.path))
    },
    | Stmt::Item(item) => match item {
      | Item::Fn(_)
      | Item::Const(_)
      | Item::Static(_)
      | Item::Use(_)
      | Item::Struct(_)
      | Item::Enum(_)
      | Item::Union(_)
      | Item::Trait(_)
      | Item::Type(_)
      | Item::Impl(_)
      | Item::Mod(_) => true,
      | Item::Macro(m) => m.ident.is_some() && m.mac.path.is_ident("macro_rules"),
      | _ => false,
    },
  }
}

fn has_glob(tree: &UseTree) -> bool {
  match tree {
    | UseTree::Path(path) => has_glob(&path.tree),
    | UseTree::Group(group) => group.items.iter().any(has_glob),
    | UseTree::Glob(_) => true,
    | UseTree::Name(_) | UseTree::Rename(_) => false,
  }
}

fn renames(tree: &UseTree, names: &mut BTreeSet<String>) {
  match tree {
    | UseTree::Path(path) => renames(&path.tree, names),
    | UseTree::Rename(rename) => {
      names.insert(rename.rename.to_string());
    },
    | UseTree::Group(group) => group.items.iter().for_each(|item| renames(item, names)),
    | UseTree::Name(_) | UseTree::Glob(_) => {},
  }
}

fn binds_quint_root(tree: &UseTree, parent_is_quint_connect: bool) -> bool {
  match tree {
    | UseTree::Path(path) => binds_quint_root(&path.tree, path.ident == "quint_connect"),
    | UseTree::Group(group) => group.items.iter().any(|item| binds_quint_root(item, parent_is_quint_connect)),
    | UseTree::Name(name) => name.ident == "quint_connect" || (name.ident == "self" && parent_is_quint_connect),
    | UseTree::Rename(rename) => rename.rename == "quint_connect",
    | UseTree::Glob(_) => false,
  }
}

impl<'a> Index<'a> {
  fn collect(&mut self, items: &'a [Item]) {
    let mut macros = Macros::default();
    macros.extend_imports(items);
    let local_quint = items.iter().filter(|item| reach::compiled(reach::item_attrs(item))).any(|item| match item {
      | Item::Mod(m) => m.ident == "quint_connect",
      | Item::Use(u) => binds_quint_root(&u.tree, false),
      | Item::ExternCrate(c) => c.rename.as_ref().is_some_and(|(_, name)| name == "quint_connect"),
      | _ => false,
    });
    for item in items.iter().filter(|item| reach::compiled(reach::item_attrs(item))) {
      let undecided = self.strict && reach::cfg(reach::item_attrs(item)) != Condition::Always;
      match item {
        | Item::Fn(f) => {
          let name = f.sig.ident.to_string();
          if undecided || self.functions.contains_key(&name) {
            self.functions.insert(name.clone(), None);
            self.item_macros.insert(name, None);
          } else {
            self.functions.insert(name.clone(), Some(f));
            self.item_macros.insert(name, Some(macros.clone()));
          }
        },
        | Item::Use(u) => {
          renames(&u.tree, &mut self.renamed);
          if (!local_quint || u.leading_colon.is_some()) && reach::cfg(&u.attrs) == Condition::Always {
            runner_imports(&u.tree, &["quint_connect", "runner"], self);
          }
        },
        | Item::Const(c) => self.bind(c.ident.to_string(), (&c.expr, runner::string_const(c)), &macros, undecided),
        | Item::Static(s) => self.bind(s.ident.to_string(), (&s.expr, None), &macros, undecided),
        | _ => {},
      }
      macros.define_macro(item);
    }
  }

  fn bind(&mut self, name: String, binding: (&'a Expr, Option<&'a LitStr>), macros: &Macros, undecided: bool) {
    if undecided || self.bindings.contains_key(&name) {
      self.bindings.insert(name.clone(), None);
      self.item_macros.insert(name, None);
    } else {
      self.bindings.insert(name.clone(), Some(binding));
      self.item_macros.insert(name, Some(macros.clone()));
    }
  }

  fn macros_at(&self, name: &str) -> Macros {
    self.item_macros.get(name).and_then(Option::as_ref).cloned().unwrap_or_default()
  }

  /// What a runner name refers to: the support runner, a file-level function that forwards to
  /// one, or any other definition or renamed import in the test file's module.
  fn callee(&self, name: &str) -> Callee {
    if self.bindings.contains_key(name) || self.renamed.contains(name) {
      return Callee::FileLocal;
    }
    match self.functions.get(name) {
      | None => Callee::Support,
      | Some(Some(f)) if forwards(f, name, &self.macros_at(name)) => Callee::Wrapper,
      | Some(_) => Callee::FileLocal,
    }
  }

  fn loaded(&self, strict: &Index<'_>, name: &str, context: Context, base: &Path, target: &Path) -> bool {
    let Ok(target) = target.canonicalize() else { return false };
    self.scan(name, context, base, &target, false)
      || (context == Context::Quint
        && strict.run_test
        && !strict.runner_configs.is_empty()
        && strict.scan(name, context, base, &target, true))
  }

  // Keep the two sets of config bindings separate. An imported config requires a checked call.
  fn scan(&self, name: &str, context: Context, base: &Path, target: &Path, imported: bool) -> bool {
    let mut seen = BTreeSet::new();
    let mut pending = vec![(name.to_owned(), false, BTreeSet::new())];
    while let Some((key, binding, specs)) = pending.pop() {
      if !seen.insert((key.clone(), binding, specs.clone())) {
        continue;
      }
      let macros = self.macros_at(&key);
      let mut scan = Scan {
        context,
        base,
        target,
        index: self,
        pending: &mut pending,
        locals: Vec::new(),
        macros: vec![macros],
        found: false,
        imported,
      };
      if binding {
        if let Some(Some((expr, _))) = self.bindings.get(&key) {
          scan.visit_expr(expr);
        }
      } else if let Some(Some(f)) = self.functions.get(&key) {
        if imported && (f.sig.asyncness.is_some() || reach::cfg(&f.attrs) != Condition::Always) {
          continue;
        }
        if key == name {
          if let Some(attr) = f.attrs.iter().find(|a| a.path().segments.last().is_some_and(|s| s.ident == "quint_test"))
          {
            return scan.driver_spec(f, attr);
          }
        }
        let mut args = Scope::default();
        args.visit_signature(&f.sig);
        args.specs = specs;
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
  visited:         BTreeSet<(String, BTreeSet<String>)>,
  functions:       BTreeMap<String, Option<ItemFn>>,
  /// Macro bindings visible at each local function's declaration.
  function_macros: BTreeMap<String, Option<Macros>>,
  sources:         BTreeSet<String>,
  copies:          BTreeSet<String>,
  items:           BTreeMap<String, Option<Expr>>,
  strings:         BTreeMap<String, LitStr>,
  configs:         BTreeMap<String, bool>,
  /// Parameters whose argument at the call being scanned names the registered spec (#1427).
  specs:           BTreeSet<String>,
  /// A `let`-bound closure with the scopes at its definition, which its captures resolve in.
  closures:        BTreeMap<String, ClosureBinding>,
  /// The block imports a glob or holds a statement the scan cannot read, either of which may hide
  /// every outer name (#1435).
  opaque:          bool,
}

struct Scan<'a> {
  context:  Context,
  base:     &'a Path,
  target:   &'a Path,
  index:    &'a Index<'a>,
  pending:  &'a mut Vec<(String, bool, BTreeSet<String>)>,
  locals:   Vec<Scope>,
  macros:   Vec<Macros>,
  found:    bool,
  imported: bool,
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

  /// The parameters of the function `name` resolves to whose argument in `call` names the
  /// registered spec.
  fn spec_params(&self, name: &str, call: &ExprCall) -> BTreeSet<String> {
    let function = match self.binding(name) {
      | Some(i) => self.locals[i].functions.get(name).cloned().flatten(),
      | None => self.index.functions.get(name).copied().flatten().cloned(),
    };
    function.map_or_else(BTreeSet::new, |f| self.matching_params(&f.sig, &call.args))
  }

  pub(super) fn matching_params(&self, sig: &Signature, args: &Punctuated<Expr, Token![,]>) -> BTreeSet<String> {
    // A `cfg` on any parameter or argument can shift every later position, so no parameter is bound.
    let parameters = sig.inputs.iter().map(|input| match input {
      | FnArg::Typed(typed) => reach::cfg(&typed.attrs),
      | FnArg::Receiver(receiver) => reach::cfg(&receiver.attrs),
    });
    let arguments = args.iter().map(|arg| reach::cfg(reach::expr_attrs(arg)));
    let aligned = parameters.chain(arguments).fold(Condition::Always, cfg_all);
    let params = sig.inputs.iter().map(|input| match input {
      | FnArg::Typed(typed) => match typed.pat.as_ref() {
        | Pat::Ident(PatIdent { ident, subpat: None, mutability, .. }) => {
          Some((ident.to_string(), mutability.is_none()))
        },
        | _ => None,
      },
      | FnArg::Receiver(_) => None,
    });
    params
      .zip(args)
      .filter_map(|(param, arg)| {
        let (name, immutable) = param?;
        parameter_spec(aligned, immutable, self.spec_matches(arg)).then_some(name)
      })
      .collect()
  }

  // Local items see the declarations in their block, never the caller's inner scopes.
  fn follow(&mut self, name: String, binding: bool, specs: BTreeSet<String>) {
    let Some(i) = self.binding(&name) else {
      self.pending.push((name, binding, specs));
      return;
    };
    let caller = self.locals.split_off(i + 1);
    let scope = &mut self.locals[i];
    if binding {
      if let Some(expr) = scope.items.get_mut(&name).and_then(Option::take) {
        self.visit_expr(&expr);
      }
    } else {
      let imported = self.imported;
      let function = scope
        .functions
        .get(&name)
        .filter(|_| scope.visited.insert((name.clone(), specs.clone())))
        .cloned()
        .flatten()
        .filter(|f| !imported || (f.sig.asyncness.is_none() && reach::cfg(&f.attrs) == Condition::Always));
      let macros = scope.function_macros.get(&name).and_then(Option::as_ref).cloned();
      if let Some(f) = function {
        let mut args = Scope::default();
        args.visit_signature(&f.sig);
        args.specs = specs;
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
        | proc_macro2::TokenTree::Ident(id) => self.wake(&id.to_string()),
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
    self.bind(id.ident.to_string(), false, false);
    visit::visit_pat_ident(self, id);
  }

  fn visit_use_name(&mut self, n: &syn::UseName) {
    self.configs.insert(n.ident.to_string(), false);
  }

  fn visit_use_rename(&mut self, n: &syn::UseRename) {
    self.configs.insert(n.rename.to_string(), false);
  }
}

impl Scope {
  fn defines(&self, name: &str) -> bool {
    self.configs.contains_key(name) || self.items.contains_key(name) || self.functions.contains_key(name)
  }

  fn bind(&mut self, name: String, config: bool, source: bool) {
    self.copies.remove(&name);
    self.specs.remove(&name);
    self.closures.remove(&name);
    if source {
      self.sources.insert(name.clone());
    } else {
      self.sources.remove(&name);
    }
    self.configs.insert(name, config);
  }

  /// With `strict`, an item whose `cfg` is not known true names nothing in the block, like a name
  /// defined twice (#1435).
  fn block(block: &Block, macros: &Macros, strict: bool) -> Self {
    let mut locals = Scope::default();
    let mut macros = macros.clone();
    for stmt in block.stmts.iter().filter(|stmt| statement_runs(reach::statement_cfg(stmt), false)) {
      let undecided = strict && reach::statement_cfg(stmt) != Condition::Always;
      locals.opaque |= !readable(stmt, &macros);
      let (name, expr, string) = match stmt {
        | Stmt::Item(Item::Fn(f)) => {
          let name = f.sig.ident.to_string();
          if undecided || locals.functions.contains_key(&name) {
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
          locals.opaque |= has_glob(&u.tree);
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
      if undecided || locals.items.contains_key(&name.to_string()) {
        locals.items.insert(name.to_string(), None);
        locals.strings.remove(&name.to_string());
        continue;
      }
      locals.items.insert(name.to_string(), Some(*expr.clone()));
      if let Some(path) = string {
        locals.strings.insert(name.to_string(), path.clone());
      }
    }
    locals
  }
}

impl<'ast> Visit<'ast> for Scan<'_> {
  fn visit_expr(&mut self, expr: &'ast Expr) {
    if !self.imported || reach::cfg(reach::expr_attrs(expr)) == Condition::Always {
      visit::visit_expr(self, expr);
    }
  }

  fn visit_expr_binary(&mut self, expr: &'ast ExprBinary) {
    if self.imported {
      let right_runs = match &expr.op {
        | BinOp::And(_) => branch_runs(reach::condition(&expr.left, self.macros()), true),
        | BinOp::Or(_) => branch_runs(reach::condition(&expr.left, self.macros()), false),
        | _ => true,
      };
      if !right_runs {
        self.visit_expr(&expr.left);
        return;
      }
    }
    visit::visit_expr_binary(self, expr);
  }

  fn visit_expr_match(&mut self, expr: &'ast ExprMatch) {
    if !self.imported {
      visit::visit_expr_match(self, expr);
      return;
    }
    let known = reach::condition(&expr.expr, self.macros());
    self.visit_expr(&expr.expr);
    // An arm runs like a statement: its `cfg` decides whether it exists, and an earlier arm that always
    // takes the scrutinee ends the match like a diverging statement ends a block.
    let mut settled = false;
    for arm in &expr.arms {
      let guard = arm.guard.as_ref().map_or(Condition::Always, |(_, guard)| reach::condition(guard, self.macros()));
      let takes = cfg_all(cfg_all(reach::cfg(&arm.attrs), arm_takes(&arm.pat, known)), guard);
      if statement_runs(takes, settled) {
        self.visit_arm(arm);
      }
      settled |= block_halts(takes, true);
    }
  }

  fn visit_field_value(&mut self, field: &'ast syn::FieldValue) {
    if !self.imported || reach::cfg(&field.attrs) == Condition::Always {
      visit::visit_field_value(self, field);
    }
  }

  fn visit_block(&mut self, block: &'ast Block) {
    let mut macros = self.macros().clone();
    macros.extend_block_imports(block);
    // Keep block items separate from sequential let bindings at their use sites.
    self.locals.push(Scope::block(block, &macros, self.imported));
    self.locals.push(Scope::default());
    self.macros.push(macros);
    let mut diverged = false;
    for stmt in &block.stmts {
      let cfg = reach::statement_cfg(stmt);
      if !statement_runs(cfg, diverged) {
        continue;
      }
      if self.imported && cfg == Condition::Unknown {
        if let Stmt::Local(local) = stmt {
          self.visit_pat(&local.pat);
        }
        continue;
      }
      if let Stmt::Expr(Expr::Closure(_), Some(_)) = stmt {
        if !closure_runs(ClosureSite::Statement, false) {
          continue;
        }
      }
      self.visit_stmt(stmt);
      self.macros_mut().define_stmt(stmt);
      let exits = reach::diverges(stmt, self.macros()) || self.imported && reach::branches_exit(stmt, self.macros());
      diverged |= block_halts(cfg, exits);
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
    if self.imported {
      return;
    }
    self.locals.push(Scope::default());
    visit::visit_expr_closure(self, expr);
    self.locals.pop();
  }

  fn visit_arm(&mut self, arm: &'ast syn::Arm) {
    if !reach::compiled(&arm.attrs) || self.imported && reach::cfg(&arm.attrs) != Condition::Always {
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
              scope.bind(id.ident.to_string(), false, false);
              scope.closures.insert(id.ident.to_string(), ClosureBinding {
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
      let name = id.ident.to_string();
      let source = local.init.as_ref().is_some_and(|init| self.reads_original(&init.expr));
      if let Some(scope) = self.locals.last_mut() {
        scope.bind(name, matches, source);
      }
    } else {
      self.visit_pat(pat);
    }
  }

  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_async(&mut self, expr: &'ast syn::ExprAsync) {
    if !self.imported {
      visit::visit_expr_async(self, expr);
    }
  }

  fn visit_expr_method_call(&mut self, method: &'ast syn::ExprMethodCall) {
    if self.imported {
      if let Expr::Call(call) = unparen(&method.receiver) {
        let runner = matches!(call.func.as_ref(), Expr::Path(path) if path.path.is_ident("run_test"))
          && self.binding("run_test").is_none()
          && !self.locals.iter().any(|scope| scope.opaque)
          && matches!(self.index.callee("run_test"), Callee::Support);
        let checked = matches!(
          (method.method.to_string().as_str(), method.args.len()),
          ("unwrap" | "unwrap_err", 0) | ("expect" | "expect_err", 1)
        );
        if reach::cfg(&call.attrs) == Condition::Always
          && call.args.len() == 2
          && call.args.iter().all(|arg| reach::cfg(reach::expr_attrs(arg)) == Condition::Always)
        {
          self.found |= imported_run(self.config_matches_target(&call.args[1]), runner, checked);
        }
      }
    }
    visit::visit_expr_method_call(self, method);
  }

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    if let Expr::Path(path) = call.func.as_ref() {
      let Some(segment) = path.path.segments.last() else { return };
      let name = segment.ident.to_string();
      if path.path.segments.len() == 1 {
        let local = self.binding(&name).is_some();
        let specs = self.spec_params(&name, call);
        self.follow(name.clone(), false, specs);
        let runner_name = name == "named_mbt_config" || RUNNERS.contains(&name.as_str());
        if local || runner_name && !runner_call(self.index.callee(&name)) {
          visit::visit_expr_call(self, call);
          return;
        }
      }
      if self.imported {
        visit::visit_expr_call(self, call);
        return;
      }
      if name == "write" && path.path.segments.iter().rev().nth(1).is_some_and(|s| s.ident == "fs") {
        self.track_copy(call);
      }
      if name == "rejected_as_named" && call.args.len() == 5 {
        if let Some(key) = runner::ident(&call.args[4]) {
          self.follow(key, false, BTreeSet::new());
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
    let name = id.to_string();
    self.wake(&name);
    if self.context == Context::Fixture {
      self.follow(name, true, BTreeSet::new());
    }
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if self.imported || mac.path.segments.last().is_some_and(|s| s.ident == "stringify") {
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
