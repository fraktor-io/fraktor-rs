// SPDX-License-Identifier: Apache-2.0
//! `mbt-negative <root>` (#1119): every `"role": "negative"` MBT registration
//! must name the divergence it caught. A control that asserts only that replay
//! failed (`replay(..).is_err()`, a non-zero exit) also passes when replay fails
//! for an unrelated reason, so it proves nothing about the mutant.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
};

use quote::ToTokens;
use serde_json::Value;
use syn::{
  punctuated::Punctuated,
  visit::{self, Visit},
  Expr, ExprCall, ExprMethodCall, ExprUnary, File, Item, ItemFn, Local, Macro, Pat, Stmt, Token, UnOp,
};

/// A status check whose only claim is that replay or a command failed.
struct FailureOnly {
  line: usize,
  text: String,
  /// The local the status was read from, when it is a plain name.
  local: Option<String>,
  /// How often the assertion itself reads that local, its message included.
  own_reads: usize,
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let [_, root] = args else {
    return Err("usage: xtask mbt-negative <repository root>".into());
  };
  enforce(Path::new(root))?;
  println!("ok");
  Ok(())
}

/// Print every failure-only assertion under `root` and fail if there is one.
pub fn enforce(root: &Path) -> Result<(), String> {
  let violations = check(root)?;
  for violation in &violations {
    eprintln!("{violation}");
  }
  if violations.is_empty() {
    return Ok(());
  }
  Err(format!(
    "{} negative MBT control(s) assert only failure; assert the diverging step, action or field (#1119)",
    violations.len()
  ))
}

/// Return one message per failure-only assertion in a negative control.
fn check(root: &Path) -> Result<Vec<String>, String> {
  let mut sources: BTreeMap<String, File> = BTreeMap::new();
  let mut violations = vec![];
  for (registration, source, test) in negative_registrations(root)? {
    if !sources.contains_key(&source) {
      let path = root.join(&source);
      let text = fs::read_to_string(&path).map_err(|err| format!("{registration}: read {source}: {err}"))?;
      let file = syn::parse_file(&text).map_err(|err| format!("{registration}: parse {source}: {err}"))?;
      sources.insert(source.clone(), file);
    }
    let functions = free_functions(&sources[&source].items);
    let name = test.rsplit("::").next().unwrap_or(&test);
    if !functions.contains_key(name) {
      violations.push(format!("{registration}: `{test}` is not a function in `{source}`"));
      continue;
    }
    for path in reachable(&functions, name) {
      for found in failure_only(functions[&path], &functions) {
        violations.push(format!(
          "{registration}: `{test}` in `{source}` line {} asserts only failure: `{}`",
          found.line, found.text
        ));
      }
    }
  }
  Ok(violations)
}

fn negative_registrations(root: &Path) -> Result<Vec<(String, String, String)>, String> {
  let directory = root.join("mbt-replays");
  let mut paths: Vec<_> = fs::read_dir(&directory)
    .map_err(|err| format!("read {}: {err}", directory.display()))?
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
    .collect();
  paths.sort();
  let mut registrations = vec![];
  for path in paths {
    let name = format!("mbt-replays/{}", path.file_name().unwrap_or_default().to_string_lossy());
    let text = fs::read_to_string(&path).map_err(|err| format!("read {name}: {err}"))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| format!("parse {name}: {err}"))?;
    if entry["role"] != "negative" {
      continue;
    }
    if let (Some(source), Some(test)) = (entry["source"].as_str(), entry["test"].as_str()) {
      if source.ends_with(".rs") {
        registrations.push((name, source.to_owned(), test.to_owned()));
      }
    }
  }
  Ok(registrations)
}

fn free_functions(items: &[Item]) -> BTreeMap<String, &ItemFn> {
  let mut functions = BTreeMap::new();
  for item in items {
    match item {
      | Item::Fn(function) => {
        functions.entry(function.sig.ident.to_string()).or_insert(function);
      },
      | Item::Mod(module) => {
        if let Some((_, nested)) = &module.content {
          for (name, function) in free_functions(nested) {
            functions.entry(name).or_insert(function);
          }
        }
      },
      | _ => (),
    }
  }
  functions
}

/// The test and every same-file free function it calls, transitively.
fn reachable(functions: &BTreeMap<String, &ItemFn>, test: &str) -> BTreeSet<String> {
  let mut seen = BTreeSet::from([test.to_owned()]);
  let mut pending = vec![test.to_owned()];
  while let Some(name) = pending.pop() {
    let mut calls = Calls(BTreeSet::new());
    calls.visit_item_fn(functions[&name]);
    for called in calls.0 {
      if functions.contains_key(&called) && seen.insert(called.clone()) {
        pending.push(called);
      }
    }
  }
  seen
}

struct Calls(BTreeSet<String>);

impl Visit<'_> for Calls {
  fn visit_expr_call(&mut self, call: &ExprCall) {
    if let Expr::Path(path) = &*call.func {
      if let Some(segment) = path.path.segments.last() {
        self.0.insert(segment.ident.to_string());
      }
    }
    visit::visit_expr_call(self, call);
  }

  fn visit_macro(&mut self, mac: &Macro) {
    if let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
      args.iter().for_each(|arg| self.visit_expr(arg));
    }
  }
}

/// Failure-only assertions in `function` whose subject is not read anywhere else.
fn failure_only(function: &ItemFn, functions: &BTreeMap<String, &ItemFn>) -> Vec<FailureOnly> {
  let mut bindings = Bindings(BTreeMap::new());
  bindings.visit_item_fn(function);
  let mut finder = Finder { found: vec![], outcomes: Outcomes { functions, bindings: bindings.0 } };
  finder.visit_item_fn(function);
  let mut reads = PathReads(BTreeMap::new());
  reads.visit_item_fn(function);
  let mut own: BTreeMap<String, usize> = BTreeMap::new();
  for found in &finder.found {
    if let Some(local) = &found.local {
      *own.entry(local.clone()).or_default() += found.own_reads;
    }
  }
  let compared = |local: &str| reads.0.get(local).copied().unwrap_or(0) > own[local];
  finder.found.into_iter().filter(|found| !found.local.as_deref().is_some_and(compared)).collect()
}

/// Reads of single-name paths, inside macros too.
struct PathReads(BTreeMap<String, usize>);

impl Visit<'_> for PathReads {
  fn visit_expr_path(&mut self, path: &syn::ExprPath) {
    if let Some(name) = path.path.get_ident() {
      *self.0.entry(name.to_string()).or_default() += 1;
    }
  }

  fn visit_macro(&mut self, mac: &Macro) {
    if let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
      args.iter().for_each(|arg| self.visit_expr(arg));
    }
  }
}

fn reads_of(local: Option<&str>, visit: impl FnOnce(&mut PathReads)) -> usize {
  let mut reads = PathReads(BTreeMap::new());
  visit(&mut reads);
  local.and_then(|local| reads.0.get(local).copied()).unwrap_or(0)
}

/// `let name = init;` in one function, inside macros too.
struct Bindings<'a>(BTreeMap<String, &'a Expr>);

impl<'a> Visit<'a> for Bindings<'a> {
  fn visit_local(&mut self, local: &'a Local) {
    let pat = match &local.pat {
      | Pat::Type(typed) => &*typed.pat,
      | pat => pat,
    };
    if let (Pat::Ident(name), Some(init)) = (pat, &local.init) {
      self.0.insert(name.ident.to_string(), &init.expr);
    }
    visit::visit_local(self, local);
  }
}

/// Decides whether an expression is the outcome of a replay.
struct Outcomes<'a> {
  functions: &'a BTreeMap<String, &'a ItemFn>,
  bindings: BTreeMap<String, &'a Expr>,
}

impl Outcomes<'_> {
  /// A call to a function of the test file, directly or through a `let` local.
  fn is_replay(&self, expr: &Expr, depth: usize) -> bool {
    match expr {
      | Expr::Paren(inner) => self.is_replay(&inner.expr, depth),
      | Expr::Group(inner) => self.is_replay(&inner.expr, depth),
      | Expr::Reference(inner) => self.is_replay(&inner.expr, depth),
      | Expr::Await(inner) => self.is_replay(&inner.base, depth),
      | Expr::Call(call) => {
        matches!(&*call.func, Expr::Path(path) if path.path.get_ident().is_some_and(|f| self.functions.contains_key(&f.to_string())))
      },
      | Expr::Path(path) if depth < 8 => path
        .path
        .get_ident()
        .and_then(|name| self.bindings.get(&name.to_string()))
        .is_some_and(|init| self.is_replay(init, depth + 1)),
      | _ => false,
    }
  }

  /// `output.status`, or `cmd.status()` and `child.wait()` behind `unwrap`, `expect`,
  /// `?`, `.await` or a `let` local: what `.success()` reads to tell a non-zero exit.
  fn is_exit_status(&self, expr: &Expr, depth: usize) -> bool {
    match expr {
      | Expr::Paren(inner) => self.is_exit_status(&inner.expr, depth),
      | Expr::Reference(inner) => self.is_exit_status(&inner.expr, depth),
      | Expr::Try(inner) => self.is_exit_status(&inner.expr, depth),
      | Expr::Await(inner) => self.is_exit_status(&inner.base, depth),
      | Expr::Field(field) => matches!(&field.member, syn::Member::Named(name) if name == "status"),
      | Expr::MethodCall(call) => match call.method.to_string().as_str() {
        | "status" | "wait" => true,
        | "unwrap" | "expect" => self.is_exit_status(&call.receiver, depth),
        | _ => false,
      },
      | Expr::Path(path) if depth < 8 => path
        .path
        .get_ident()
        .and_then(|name| self.bindings.get(&name.to_string()))
        .is_some_and(|init| self.is_exit_status(init, depth + 1)),
      | _ => false,
    }
  }

  /// `Some(subject)` when `condition` holds exactly when a replay or a command
  /// failed. The subject is the local the status was read from, if it is a name.
  fn failure_subject(&self, condition: &Expr, negated: bool) -> Option<Option<String>> {
    match condition {
      | Expr::Paren(inner) => self.failure_subject(&inner.expr, negated),
      | Expr::Group(inner) => self.failure_subject(&inner.expr, negated),
      | Expr::Unary(ExprUnary { op: UnOp::Not(_), expr, .. }) => self.failure_subject(expr, !negated),
      | Expr::MethodCall(call) if call.args.is_empty() => {
        let fails = match call.method.to_string().as_str() {
          | "is_err" => !negated && self.is_replay(&call.receiver, 0),
          | "is_ok" => negated && self.is_replay(&call.receiver, 0),
          | "success" => negated && self.is_exit_status(&call.receiver, 0),
          | _ => false,
        };
        fails.then(|| status_owner(call))
      },
      | _ => None,
    }
  }
}

struct Finder<'a> {
  found: Vec<FailureOnly>,
  outcomes: Outcomes<'a>,
}

impl Visit<'_> for Finder<'_> {
  fn visit_macro(&mut self, mac: &Macro) {
    let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) else {
      return;
    };
    let assertion = mac.path.is_ident("assert") || mac.path.is_ident("debug_assert");
    if let Some(local) = args.first().filter(|_| assertion).and_then(|c| self.outcomes.failure_subject(c, false)) {
      let line = mac.path.segments[0].ident.span().start().line;
      let own_reads = reads_of(local.as_deref(), |reads| reads.visit_macro(mac));
      self.found.push(FailureOnly { line, text: tokens(mac), local, own_reads });
    }
    args.iter().for_each(|arg| self.visit_expr(arg));
  }

  fn visit_stmt(&mut self, stmt: &Stmt) {
    // `replay(..).unwrap_err();` drops the error it was meant to compare.
    if let Stmt::Expr(Expr::MethodCall(call), Some(_)) = stmt {
      if matches!(call.method.to_string().as_str(), "unwrap_err" | "expect_err")
        && self.outcomes.is_replay(&call.receiver, 0)
      {
        let line = call.method.span().start().line;
        let local = status_owner(call);
        let own_reads = reads_of(local.as_deref(), |reads| reads.visit_stmt(stmt));
        self.found.push(FailureOnly { line, text: tokens(stmt), local, own_reads });
      }
    }
    visit::visit_stmt(self, stmt);
  }
}

fn tokens(node: &impl ToTokens) -> String {
  node.to_token_stream().to_string()
}

/// The local a status is read from: `result.is_err()`, `output.status.success()`.
fn status_owner(call: &ExprMethodCall) -> Option<String> {
  let mut receiver = &*call.receiver;
  while let Expr::Field(field) = receiver {
    receiver = &field.base;
  }
  match receiver {
    | Expr::Path(path) => path.path.get_ident().map(ToString::to_string),
    | _ => None,
  }
}
