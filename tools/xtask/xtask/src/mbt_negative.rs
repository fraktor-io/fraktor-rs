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

use proc_macro2::TokenStream;
use quote::ToTokens;
use serde_json::Value;
use syn::{
  parse::ParseStream,
  punctuated::Punctuated,
  visit::{self, Visit},
  Expr, ExprCall, ExprLit, ExprUnary, File, Item, ItemFn, Lit, Local, Macro, Pat, Stmt, Token, UnOp,
};

/// The free functions of one file, keyed by module path and name (`["tests", "rejects"]`).
type Functions<'a> = BTreeMap<Vec<String>, &'a ItemFn>;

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
    let mut functions = Functions::new();
    free_functions(&sources[&source].items, &[], &mut functions);
    // The registered path starts at the test target or crate root; the file's own path is its longest matching tail.
    let registered: Vec<String> = test.split("::").map(str::to_owned).collect();
    let Some(test_path) = functions.keys().filter(|key| registered.ends_with(key)).max_by_key(|key| key.len()) else {
      violations.push(format!("{registration}: `{test}` is not a function in `{source}`"));
      continue;
    };
    for path in reachable(&functions, test_path) {
      for found in failure_only(&path, &functions) {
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

fn free_functions<'a>(items: &'a [Item], scope: &[String], functions: &mut Functions<'a>) {
  for item in items {
    match item {
      | Item::Fn(function) => {
        functions.insert([scope, &[function.sig.ident.to_string()]].concat(), function);
      },
      | Item::Mod(module) => {
        if let Some((_, nested)) = &module.content {
          free_functions(nested, &[scope, &[module.ident.to_string()]].concat(), functions);
        }
      },
      | _ => (),
    }
  }
}

/// The function a call path names from `scope`: the innermost enclosing module that has it,
/// which is what `use super::*` in a test module gives.
fn resolve(functions: &Functions, scope: &[String], path: &syn::Path) -> Option<Vec<String>> {
  let mut scope = scope.to_vec();
  let mut segments: Vec<String> = path.segments.iter().map(|segment| segment.ident.to_string()).collect();
  while let Some(first) = segments.first().cloned() {
    match first.as_str() {
      | "self" => (),
      | "super" => {
        scope.pop();
      },
      | "crate" => scope.clear(),
      | _ => break,
    }
    segments.remove(0);
  }
  (0..=scope.len()).rev().map(|depth| [&scope[..depth], &segments].concat()).find(|key| functions.contains_key(key))
}

/// The test and every same-file free function it calls, transitively.
fn reachable(functions: &Functions, test: &[String]) -> BTreeSet<Vec<String>> {
  let mut seen = BTreeSet::from([test.to_vec()]);
  let mut pending = vec![test.to_vec()];
  while let Some(path) = pending.pop() {
    let mut calls = Calls(vec![]);
    calls.visit_item_fn(functions[&path]);
    for called in calls.0 {
      if let Some(found) = resolve(functions, &path[..path.len() - 1], &called) {
        if seen.insert(found.clone()) {
          pending.push(found);
        }
      }
    }
  }
  seen
}

struct Calls(Vec<syn::Path>);

impl Visit<'_> for Calls {
  fn visit_expr_call(&mut self, call: &ExprCall) {
    if let Expr::Path(path) = &*call.func {
      self.0.push(path.path.clone());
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
fn failure_only(path: &[String], functions: &Functions) -> Vec<FailureOnly> {
  let function = functions[path];
  let mut bindings = Bindings(BTreeMap::new());
  bindings.visit_item_fn(function);
  let scope = &path[..path.len() - 1];
  let mut finder = Finder { found: vec![], outcomes: Outcomes { functions, scope, bindings: bindings.0 } };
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
  functions: &'a Functions<'a>,
  /// The module of the function being checked.
  scope: &'a [String],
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
        matches!(&*call.func, Expr::Path(path) if resolve(self.functions, self.scope, &path.path).is_some())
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
        fails.then(|| plain_local(&call.receiver))
      },
      | Expr::Macro(mac) if mac.mac.path.is_ident("matches") => {
        let (subject, pattern) = mac.mac.parse_body_with(subject_and_pattern).ok()?;
        let variant = wildcard_variant(&pattern?)?;
        ((variant == "Err") != negated && self.is_replay(&subject, 0)).then(|| plain_local(&subject))
      },
      | _ => None,
    }
  }

  /// `assert_eq!(replay(..).is_err(), true)`, `assert_ne!(replay(..), Ok(()))`: an equality
  /// whose only claim is failure, in either argument order.
  fn equality_subject(&self, left: &Expr, right: &Expr, not_equal: bool) -> Option<Option<String>> {
    [(left, right), (right, left)].into_iter().find_map(|(value, other)| match other {
      | Expr::Lit(ExprLit { lit: Lit::Bool(literal), .. }) => self.failure_subject(value, literal.value == not_equal),
      | Expr::Call(call) if not_equal && is_ok_unit(call) => self.is_replay(value, 0).then(|| plain_local(value)),
      | _ => None,
    })
  }
}

/// `matches!(subject, pattern)`; the pattern is `None` when a guard follows it.
fn subject_and_pattern(input: ParseStream) -> syn::Result<(Expr, Option<Pat>)> {
  let subject = input.parse()?;
  input.parse::<Token![,]>()?;
  let pattern = Pat::parse_multi_with_leading_vert(input)?;
  input.parse::<Option<Token![,]>>()?;
  let rest: TokenStream = input.parse()?;
  Ok((subject, rest.is_empty().then_some(pattern)))
}

/// `"Err"` for `Err(_)` or `Err(..)`, `"Ok"` for `Ok(_)` or `Ok(..)`: a pattern that names no value.
fn wildcard_variant(pattern: &Pat) -> Option<&'static str> {
  let Pat::TupleStruct(variant) = pattern else {
    return None;
  };
  let variant_name = ["Ok", "Err"].into_iter().find(|name| variant.path.is_ident(name))?;
  variant.elems.iter().all(|element| matches!(element, Pat::Wild(_) | Pat::Rest(_))).then_some(variant_name)
}

fn is_ok_unit(call: &ExprCall) -> bool {
  matches!(&*call.func, Expr::Path(path) if path.path.is_ident("Ok"))
    && matches!(call.args.iter().collect::<Vec<_>>().as_slice(), [Expr::Tuple(unit)] if unit.elems.is_empty())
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
    let name = mac.path.segments.last().map(|segment| segment.ident.to_string()).unwrap_or_default();
    let subject = match (name.trim_start_matches("debug_"), args.len()) {
      | ("assert", 1..) => self.outcomes.failure_subject(&args[0], false),
      | ("assert_eq" | "assert_ne", 2..) => self.outcomes.equality_subject(&args[0], &args[1], name.ends_with("_ne")),
      | _ => None,
    };
    if let Some(local) = subject {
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
        let local = plain_local(&call.receiver);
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

/// The local a status is read from: `result` in `result.is_err()`, `output` in `output.status.success()`.
fn plain_local(expr: &Expr) -> Option<String> {
  match expr {
    | Expr::Paren(inner) => plain_local(&inner.expr),
    | Expr::Reference(inner) => plain_local(&inner.expr),
    | Expr::Field(field) => plain_local(&field.base),
    | Expr::Path(path) => path.path.get_ident().map(ToString::to_string),
    | _ => None,
  }
}
