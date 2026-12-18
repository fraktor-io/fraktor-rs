// SPDX-License-Identifier: Apache-2.0
//! Resolve replay reads from Rust syntax without expanding macros or running the test.
mod runner;

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
};

use serde::Deserialize;
use syn::{
  punctuated::Punctuated,
  visit::{self, Visit},
  Block, Expr, ExprCall, ExprLit, ExprPath, Item, ItemFn, Lit, LitStr, Local, Macro, MetaNameValue, Pat, ReturnType,
  Stmt, Token, Type, TypeParamBound,
};
use trace_read_domain::{argument, driver_read, follow, reads, Call, Context, Observation};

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
    let name = self.test.rsplit("::").next().unwrap();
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
        for trace in fixtures {
          let target = file(root, trace, ".json")?;
          if !index.loaded(name, Context::Fixture, source.parent().unwrap(), &target) {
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
    for item in scope {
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

#[derive(Default)]
struct Index<'a> {
  negative:  bool,
  functions: BTreeMap<String, Option<&'a ItemFn>>,
  bindings:  BTreeMap<String, Option<(&'a Expr, Option<&'a LitStr>)>>,
}

impl<'a> Index<'a> {
  fn collect(&mut self, items: &'a [Item]) {
    for item in items {
      let (name, expr, string) = match item {
        | Item::Fn(f) => {
          self.functions.entry(f.sig.ident.to_string()).and_modify(|v| *v = None).or_insert(Some(f));
          continue;
        },
        | Item::Const(c) => (&c.ident, &c.expr, runner::string_const(c)),
        | Item::Static(s) => (&s.ident, &s.expr, None),
        | _ => continue,
      };
      self.bindings.entry(name.to_string()).and_modify(|v| *v = None).or_insert(Some((expr, string)));
    }
  }

  fn loaded(&self, name: &str, context: Context, base: &Path, target: &Path) -> bool {
    let Ok(target) = target.canonicalize() else { return false };
    let mut seen = BTreeSet::new();
    let mut pending = vec![(name.to_owned(), context, false)];
    while let Some((key, context, binding)) = pending.pop() {
      if !seen.insert((key.clone(), context, binding)) {
        continue;
      }
      let mut scan =
        Scan { context, base, target: &target, index: self, pending: &mut pending, locals: Vec::new(), found: false };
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
        scan.visit_block(&f.block);
      }
      if scan.found {
        return true;
      }
    }
    false
  }
}

#[derive(Default)]
struct Scope {
  sources: BTreeSet<String>,
  copies:  BTreeSet<String>,
  items:   BTreeMap<String, Option<Expr>>,
  strings: BTreeMap<String, LitStr>,
  configs: BTreeMap<String, bool>,
}

struct Scan<'a> {
  context: Context,
  base:    &'a Path,
  target:  &'a Path,
  index:   &'a Index<'a>,
  pending: &'a mut Vec<(String, Context, bool)>,
  locals:  Vec<Scope>,
  found:   bool,
}

impl Scan<'_> {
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

  fn follow_helper(&mut self, key: String) {
    let unique = self.index.functions.get(&key).is_some_and(Option::is_some);
    if let Some(next) = follow(self.context, Observation::Helper, unique) {
      self.pending.push((key, next, false));
    }
  }

  fn same_path(&self, path: &LitStr) -> bool {
    self.base.join(path.value()).canonicalize().is_ok_and(|p| p == self.target)
  }

  fn record(&mut self, kind: Observation, path: &LitStr) {
    self.found |= reads(self.context, kind, self.same_path(path));
  }
}

impl<'ast> Visit<'ast> for Scan<'_> {
  fn visit_block(&mut self, block: &'ast Block) {
    let mut locals = Scope::default();
    for stmt in &block.stmts {
      let (name, expr, string) = match stmt {
        | Stmt::Item(Item::Const(c)) => (&c.ident, &c.expr, runner::string_const(c)),
        | Stmt::Item(Item::Static(s)) => (&s.ident, &s.expr, None),
        | _ => continue,
      };
      locals.items.insert(name.to_string(), Some(*expr.clone()));
      if let Some(path) = string {
        locals.strings.insert(name.to_string(), path.clone());
      }
    }
    self.locals.push(locals);
    visit::visit_block(self, block);
    self.locals.pop();
  }

  fn visit_local(&mut self, local: &'ast Local) {
    visit::visit_local(self, local);
    let pat = match &local.pat {
      | Pat::Type(typed) => typed.pat.as_ref(),
      | other => other,
    };
    if let Pat::Ident(id) = pat {
      let matches =
        id.mutability.is_none() && local.init.as_ref().is_some_and(|init| self.config_matches_target(&init.expr));
      let name = id.ident.to_string();
      let source = local.init.as_ref().is_some_and(|init| self.reads_original(&init.expr));
      let scope = self.locals.last_mut().unwrap();
      scope.sources.remove(&name);
      scope.copies.remove(&name);
      if source {
        scope.sources.insert(name.clone());
      }
      scope.configs.insert(name, matches);
    }
  }

  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    let mut kind = Call::Other;
    if let Expr::Path(path) = call.func.as_ref() {
      let name = path.path.segments.last().unwrap().ident.to_string();
      if path.path.segments.len() == 1 {
        self.follow_helper(name.clone());
      }
      if name == "write" && path.path.segments.iter().rev().nth(1).is_some_and(|s| s.ident == "fs") {
        self.track_copy(call);
      }
      if name == "rejected_as_named" && call.args.len() == 5 {
        if let Some(key) = runner::ident(&call.args[4]) {
          self.follow_helper(key);
        }
      }
      if name == "run_test" && call.args.len() == 2 {
        self.found |= self.config_matches_target(&call.args[1]);
      }
      if name == "named_mbt_config" {
        kind = Call::NamedConfig;
      } else if matches!(
        name.as_str(),
        "run_mbt"
          | "run_mbt_with_step"
          | "replay_mbt"
          | "assert_rejects_mutants"
          | "assert_rejects_mutants_at"
          | "assert_rejects_mutants_at_with_start"
          | "assert_rejects_mutants_with_start"
          | "assert_rejects_run_mutants"
      ) {
        kind = Call::Runner;
      }
    } else {
      self.visit_expr(&call.func);
    }
    let previous = self.context;
    for (i, arg) in call.args.iter().enumerate() {
      self.context = argument(previous, kind, i == 0);
      self.visit_expr(arg);
    }
    self.context = previous;
  }

  fn visit_expr_path(&mut self, path: &'ast ExprPath) {
    if let Some(ident) = path.path.get_ident() {
      let name = ident.to_string();
      if let Some(slot) = self.locals.iter_mut().rev().find_map(|scope| scope.items.get_mut(&name)) {
        // Leave the name in scope while visiting its initializer to break cycles.
        if follow(self.context, Observation::Binding, slot.is_some()).is_some() {
          let expr = slot.take().unwrap();
          self.visit_expr(&expr);
        }
        return;
      }
      let unique = self.index.bindings.get(&name).is_some_and(Option::is_some);
      if let Some(next) = follow(self.context, Observation::Binding, unique) {
        self.pending.push((name, next, true));
      }
    }
  }

  fn visit_expr_lit(&mut self, expr: &'ast ExprLit) {
    if let Lit::Str(path) = &expr.lit {
      if path.value().ends_with(".qnt") {
        self.record(Observation::Literal, path);
      }
    }
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if mac.path.is_ident("stringify") {
      return;
    }
    let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) else { return };
    if mac.path.is_ident("include_str") || mac.path.is_ident("include_bytes") {
      if let Some(Expr::Lit(ExprLit { lit: Lit::Str(path), .. })) = args.first().filter(|_| args.len() == 1) {
        self.record(Observation::Include, path);
      }
    } else {
      for arg in &args {
        visit::visit_expr(self, arg);
      }
    }
  }
}
