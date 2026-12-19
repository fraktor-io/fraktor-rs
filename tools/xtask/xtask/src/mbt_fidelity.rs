// SPDX-License-Identifier: Apache-2.0
//! `mbt-fidelity <root> [--io-adaptor]` (#1641): a registration with a `fidelity`
//! contract must reach its declared production operations and compare through its
//! declared comparators. Linked negative controls must also assert a concrete
//! divergence through the same operations and comparators.
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  fs,
  path::Path,
};

use proc_macro2::{Delimiter, TokenTree};
use serde_json::Value;
use syn::{
  parse::Parser,
  punctuated::Punctuated,
  visit::{self, Visit},
  BinOp, Block, Expr, ExprIf, ExprWhile, Item, Macro, Token,
};

/// The call targets and comparators a fidelity registration requires.
#[derive(Clone, Debug)]
struct Contract {
  operations:  Vec<String>,
  comparators: Vec<String>,
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let (root, io_adaptor) = match args {
    | [_, root] => (Path::new(root), false),
    | [_, root, flag] if flag == "--io-adaptor" => (Path::new(root), true),
    | _ => return Err("usage: xtask mbt-fidelity <repository root> [--io-adaptor]".into()),
  };
  let violations = check(root, io_adaptor)?;
  if violations.is_empty() {
    println!("ok");
    Ok(())
  } else {
    Err(violations.join("\n"))
  }
}

fn check(root: &Path, io_adaptor: bool) -> Result<Vec<String>, String> {
  let entries = entries(root)?;
  let mut violations = Vec::new();
  for (id, entry) in &entries {
    if entry["role"] != "positive" || (io_adaptor && entry["layer"] != "io-adaptor") {
      continue;
    }
    let Some(fidelity) = entry.get("fidelity") else {
      continue;
    };
    let registration = format!("mbt-replays/{id}.json");
    let contract = match contract(fidelity) {
      | Ok(contract) => contract,
      | Err(reason) => {
        violations.push(format!("[REPLAY_CONTRACT_INVALID] {registration}: {reason}"));
        continue;
      },
    };
    check_replay(root, &registration, entry, &contract, false, &mut violations)?;
    let controls = entry["negative_controls"].as_array().map(Vec::as_slice).unwrap_or_default();
    for control in controls.iter().filter_map(Value::as_str) {
      let Some(negative) = entries.get(control) else {
        continue;
      };
      if negative["role"] != "negative" {
        continue;
      }
      let path = format!("mbt-replays/{control}.json");
      check_replay(root, &path, negative, &contract, true, &mut violations)?;
    }
  }
  Ok(violations)
}

fn entries(root: &Path) -> Result<BTreeMap<String, Value>, String> {
  let directory = root.join("mbt-replays");
  let read_error = |err| format!("read {}: {err}", directory.display());
  let mut paths = Vec::new();
  for entry in fs::read_dir(&directory).map_err(read_error)? {
    let path = entry.map_err(read_error)?.path();
    if path.extension().is_some_and(|ext| ext == "json") {
      paths.push(path);
    }
  }
  paths.sort();
  let mut entries = BTreeMap::new();
  for path in paths {
    let id =
      path.file_stem().and_then(|stem| stem.to_str()).ok_or_else(|| format!("invalid ID: {}", path.display()))?;
    let name = format!("mbt-replays/{id}.json");
    let text = fs::read_to_string(&path).map_err(|err| format!("read {name}: {err}"))?;
    let value: Value = serde_json::from_str(&text).map_err(|err| format!("parse {name}: {err}"))?;
    entries.insert(id.to_owned(), value);
  }
  Ok(entries)
}

fn contract(value: &Value) -> Result<Contract, String> {
  let names = |field: &str| -> Result<Vec<String>, String> {
    let listed =
      value[field].as_array().ok_or_else(|| format!("`fidelity.{field}` must be a non-empty array of names"))?;
    let names: Vec<String> = listed
      .iter()
      .map(|name| {
        name
          .as_str()
          .filter(|name| !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
          .map(str::to_owned)
          .ok_or_else(|| format!("`fidelity.{field}` contains an invalid name: {name}"))
      })
      .collect::<Result<_, _>>()?;
    if names.is_empty() {
      return Err(format!("`fidelity.{field}` must be non-empty"));
    }
    Ok(names)
  };
  Ok(Contract { operations: names("operations")?, comparators: names("comparators")? })
}

fn check_replay(
  root: &Path,
  registration: &str,
  entry: &Value,
  contract: &Contract,
  negative: bool,
  violations: &mut Vec<String>,
) -> Result<(), String> {
  let source = entry["source"].as_str().unwrap_or_default();
  let test = entry["test"].as_str().unwrap_or_default();
  let text = match fs::read_to_string(root.join(source)) {
    | Ok(text) => text,
    | Err(error) => {
      violations.push(format!("[REPLAY_FIDELITY_SOURCE_MISSING] {registration}: read `{source}`: {error}"));
      return Ok(());
    },
  };
  let parsed = match syn::parse_file(&text) {
    | Ok(parsed) => parsed,
    | Err(error) => {
      violations.push(format!("[REPLAY_FIDELITY_SOURCE_INVALID] {registration}: parse `{source}`: {error}"));
      return Ok(());
    },
  };
  let mut functions: BTreeMap<String, Vec<&Block>> = BTreeMap::new();
  collect_functions(&parsed.items, &mut functions);
  let name = test.rsplit("::").next().unwrap_or(test);
  if !functions.contains_key(name) {
    violations.push(format!("[REPLAY_FIDELITY_TEST_MISSING] {registration}: `{test}` is not in `{source}`"));
    return Ok(());
  }
  let reachable = reachable(&functions, name);
  let mut calls = BTreeSet::new();
  for (_, block) in &reachable {
    collect_calls(block, &mut calls);
  }
  for operation in &contract.operations {
    if !calls.contains(operation) {
      violations.push(format!(
        "[REPLAY_OPERATION_NOT_REACHED] {registration}: `{test}` in `{source}` does not invoke operation `{operation}`"
      ));
    }
  }
  for comparator in &contract.comparators {
    let definitions: Vec<&Block> =
      reachable.iter().filter(|(name, _)| name == comparator).map(|(_, block)| *block).collect();
    if definitions.is_empty() {
      violations.push(format!(
        "[REPLAY_COMPARATOR_NOT_REACHED] {registration}: `{test}` in `{source}` does not reach comparator `{comparator}`"
      ));
      continue;
    }
    for definition in definitions {
      if !has_guarded_comparison(definition) {
        violations.push(format!(
          "[REPLAY_COMPARISON_MISSING] {registration}: comparator `{comparator}` in `{source}` does not compare and \
           diverge on a difference"
        ));
      }
    }
  }
  if negative && !asserts_concrete_divergence(&reachable, contract) {
    violations.push(format!(
      "[NEGATIVE_CONTROL_MISSING_DIVERGENCE] {registration}: `{test}` in `{source}` does not assert a concrete \
       divergence through the replay comparison"
    ));
  }
  Ok(())
}

fn collect_functions<'a>(items: &'a [Item], functions: &mut BTreeMap<String, Vec<&'a Block>>) {
  for item in items {
    match item {
      | Item::Fn(function) => {
        functions.entry(function.sig.ident.to_string()).or_default().push(&function.block);
      },
      | Item::Mod(module) => {
        if let Some((_, items)) = &module.content {
          collect_functions(items, functions);
        }
      },
      | Item::Impl(implementation) => {
        for item in &implementation.items {
          if let syn::ImplItem::Fn(function) = item {
            functions.entry(function.sig.ident.to_string()).or_default().push(&function.block);
          }
        }
      },
      | _ => {},
    }
  }
}

fn reachable<'a>(functions: &BTreeMap<String, Vec<&'a Block>>, test: &str) -> Vec<(String, &'a Block)> {
  let mut seen = BTreeSet::from([test.to_owned()]);
  let mut pending = VecDeque::from([test.to_owned()]);
  let mut found = Vec::new();
  while let Some(name) = pending.pop_front() {
    let Some(definitions) = functions.get(&name) else {
      continue;
    };
    for block in definitions {
      found.push((name.clone(), *block));
      let mut calls = BTreeSet::new();
      collect_calls(block, &mut calls);
      for called in calls {
        if functions.contains_key(&called) && seen.insert(called.clone()) {
          pending.push_back(called);
        }
      }
    }
  }
  found
}

fn collect_calls(block: &Block, calls: &mut BTreeSet<String>) {
  let mut collector = Calls(calls);
  collector.visit_block(block);
}

struct Calls<'a>(&'a mut BTreeSet<String>);

impl Visit<'_> for Calls<'_> {
  fn visit_expr_call(&mut self, call: &syn::ExprCall) {
    if let Expr::Path(path) = &*call.func {
      if let Some(segment) = path.path.segments.last() {
        self.0.insert(segment.ident.to_string());
      }
    }
    visit::visit_expr_call(self, call);
  }

  fn visit_expr_method_call(&mut self, call: &syn::ExprMethodCall) {
    self.0.insert(call.method.to_string());
    visit::visit_expr_method_call(self, call);
  }

  fn visit_expr_closure(&mut self, _: &syn::ExprClosure) {}

  fn visit_macro(&mut self, mac: &Macro) {
    if let Some(arguments) = parse_macro_arguments(mac) {
      for expression in arguments {
        self.visit_expr(&expression);
      }
    } else {
      token_calls(mac.tokens.clone(), self.0);
    }
  }
}

fn token_calls(tokens: proc_macro2::TokenStream, calls: &mut BTreeSet<String>) {
  let trees: Vec<TokenTree> = tokens.into_iter().collect();
  for (index, tree) in trees.iter().enumerate() {
    if let TokenTree::Ident(ident) = tree {
      if let Some(TokenTree::Group(group)) = trees.get(index + 1) {
        if group.delimiter() == Delimiter::Parenthesis {
          calls.insert(ident.to_string());
        }
      }
    }
    if let TokenTree::Group(group) = tree {
      token_calls(group.stream(), calls);
    }
  }
}

fn parse_macro_arguments(mac: &Macro) -> Option<Vec<Expr>> {
  Punctuated::<Expr, Token![,]>::parse_terminated
    .parse2(mac.tokens.clone())
    .map(|arguments| arguments.into_iter().collect())
    .ok()
}

fn macro_arguments(mac: &Macro) -> Vec<Expr> {
  parse_macro_arguments(mac).unwrap_or_default()
}

fn has_guarded_comparison(block: &Block) -> bool {
  let mut finder = Guards { found: false };
  finder.visit_block(block);
  finder.found
}

struct Guards {
  found: bool,
}

impl Visit<'_> for Guards {
  fn visit_expr_if(&mut self, expression: &ExprIf) {
    let then_diverges = diverges(&expression.then_branch);
    let else_diverges = expression.else_branch.as_ref().is_some_and(|(_, branch)| expression_diverges(branch));
    if has_comparison(&expression.cond) && (then_diverges || else_diverges) {
      self.found = true;
    }
    visit::visit_expr_if(self, expression);
  }

  fn visit_expr_while(&mut self, expression: &ExprWhile) {
    if has_comparison(&expression.cond) && diverges(&expression.body) {
      self.found = true;
    }
    visit::visit_expr_while(self, expression);
  }

  fn visit_expr_closure(&mut self, _: &syn::ExprClosure) {}

  fn visit_macro(&mut self, mac: &Macro) {
    let name = mac.path.segments.last().map(|segment| segment.ident.to_string()).unwrap_or_default();
    let arguments = macro_arguments(mac);
    match name.as_str() {
      | "assert_eq" | "assert_ne" | "debug_assert_eq" | "debug_assert_ne" => {
        if arguments.len() >= 2 && !(constant(&arguments[0]) && constant(&arguments[1])) {
          self.found = true;
        }
      },
      | "assert" | "debug_assert" => {
        if arguments.first().is_some_and(has_comparison) {
          self.found = true;
        }
      },
      | _ => {},
    }
  }
}

/// A compile-time constant expression, including literal arithmetic and tuples of constants.
fn constant(expression: &Expr) -> bool {
  match expression {
    | Expr::Paren(inner) => constant(&inner.expr),
    | Expr::Group(inner) => constant(&inner.expr),
    | Expr::Reference(inner) => constant(&inner.expr),
    | Expr::Lit(_) => true,
    | Expr::Unary(unary) => constant(&unary.expr),
    | Expr::Binary(binary) => constant(&binary.left) && constant(&binary.right),
    | Expr::Tuple(tuple) => tuple.elems.iter().all(constant),
    | Expr::Array(array) => array.elems.iter().all(constant),
    | _ => false,
  }
}

fn has_comparison(expression: &Expr) -> bool {
  let mut finder = Comparison { found: false };
  finder.visit_expr(expression);
  finder.found
}

struct Comparison {
  found: bool,
}

impl Visit<'_> for Comparison {
  fn visit_expr_binary(&mut self, expression: &syn::ExprBinary) {
    if matches!(expression.op, BinOp::Eq(_) | BinOp::Ne(_) | BinOp::Lt(_) | BinOp::Le(_) | BinOp::Gt(_) | BinOp::Ge(_))
      && (is_value(&expression.left) || is_value(&expression.right))
    {
      self.found = true;
    }
    visit::visit_expr_binary(self, expression);
  }

  fn visit_expr_closure(&mut self, _: &syn::ExprClosure) {}
}

/// A comparison operand that reads an observed value rather than only method results or literals.
fn is_value(expression: &Expr) -> bool {
  match expression {
    | Expr::Paren(inner) => is_value(&inner.expr),
    | Expr::Reference(inner) => is_value(&inner.expr),
    | Expr::Group(inner) => is_value(&inner.expr),
    | Expr::Path(_) | Expr::Field(_) | Expr::Index(_) | Expr::Try(_) => true,
    | _ => false,
  }
}

fn diverges(block: &Block) -> bool {
  let mut finder = Divergence { found: false };
  finder.visit_block(block);
  finder.found
}

fn expression_diverges(expression: &Expr) -> bool {
  let mut finder = Divergence { found: false };
  finder.visit_expr(expression);
  finder.found
}

struct Divergence {
  found: bool,
}

impl Divergence {
  fn expression_has_err(&mut self, expression: &Expr) {
    let mut finder = ContainsErr { found: false };
    finder.visit_expr(expression);
    self.found |= finder.found;
  }
}

impl Visit<'_> for Divergence {
  fn visit_expr_return(&mut self, expression: &syn::ExprReturn) {
    if let Some(value) = &expression.expr {
      self.expression_has_err(value);
    }
  }

  fn visit_macro(&mut self, mac: &Macro) {
    let name = mac.path.segments.last().map(|segment| segment.ident.to_string()).unwrap_or_default();
    if matches!(
      name.as_str(),
      "panic" | "unreachable" | "assert" | "assert_eq" | "assert_ne" | "debug_assert" | "todo" | "unimplemented"
    ) {
      self.found = true;
    }
  }

  fn visit_expr_closure(&mut self, _: &syn::ExprClosure) {}
}

struct ContainsErr {
  found: bool,
}

impl Visit<'_> for ContainsErr {
  fn visit_expr_call(&mut self, call: &syn::ExprCall) {
    if let Expr::Path(path) = &*call.func {
      if path.path.segments.last().is_some_and(|segment| segment.ident == "Err") {
        self.found = true;
      }
    }
    visit::visit_expr_call(self, call);
  }
}

fn asserts_concrete_divergence(functions: &[(String, &Block)], contract: &Contract) -> bool {
  let mut names: BTreeSet<&str> = contract.operations.iter().chain(&contract.comparators).map(String::as_str).collect();
  names.extend(functions.iter().map(|(name, _)| name.as_str()));
  let mut derived = BTreeSet::new();
  for (_, block) in functions {
    let mut bindings = Bindings { names: &names, derived: &mut derived };
    bindings.visit_block(block);
  }
  let mut finder = Divergences { names: &names, derived: &derived, found: false };
  for (_, block) in functions {
    finder.visit_block(block);
  }
  finder.found
}

struct Bindings<'a> {
  names:   &'a BTreeSet<&'a str>,
  derived: &'a mut BTreeSet<String>,
}

impl<'a> Visit<'_> for Bindings<'a> {
  fn visit_local(&mut self, local: &syn::Local) {
    if let (syn::Pat::Ident(identifier), Some(init)) = (&local.pat, &local.init) {
      if mentions_contract(&init.expr, self.names) {
        self.derived.insert(identifier.ident.to_string());
      }
    }
    visit::visit_local(self, local);
  }
}

fn mentions_contract(expression: &Expr, names: &BTreeSet<&str>) -> bool {
  let mut finder = Mentions { names, found: false };
  finder.visit_expr(expression);
  finder.found
}

struct Mentions<'a> {
  names: &'a BTreeSet<&'a str>,
  found: bool,
}

impl Visit<'_> for Mentions<'_> {
  fn visit_expr_call(&mut self, call: &syn::ExprCall) {
    if let Expr::Path(path) = &*call.func {
      if path.path.segments.last().is_some_and(|segment| self.names.contains(segment.ident.to_string().as_str())) {
        self.found = true;
      }
    }
    visit::visit_expr_call(self, call);
  }

  fn visit_expr_method_call(&mut self, call: &syn::ExprMethodCall) {
    if self.names.contains(call.method.to_string().as_str()) {
      self.found = true;
    }
    visit::visit_expr_method_call(self, call);
  }
}

struct Divergences<'a> {
  names:   &'a BTreeSet<&'a str>,
  derived: &'a BTreeSet<String>,
  found:   bool,
}

impl Visit<'_> for Divergences<'_> {
  fn visit_expr_closure(&mut self, _: &syn::ExprClosure) {}

  fn visit_macro(&mut self, mac: &Macro) {
    let name = mac.path.segments.last().map(|segment| segment.ident.to_string()).unwrap_or_default();
    let arguments = macro_arguments(mac);
    if matches!(name.as_str(), "assert_eq" | "assert_ne") && arguments.len() >= 2 {
      let (left, right) = (&arguments[0], &arguments[1]);
      let left_subject = is_subject(left, self.names, self.derived);
      let right_subject = is_subject(right, self.names, self.derived);
      if (left_subject && concrete(right)) || (right_subject && concrete(left)) {
        self.found = true;
      }
    } else if matches!(name.as_str(), "assert" | "debug_assert") {
      if arguments.first().is_some_and(|argument| concrete_comparison(argument, self.names, self.derived)) {
        self.found = true;
      }
    }
  }
}

fn is_subject(expression: &Expr, names: &BTreeSet<&str>, derived: &BTreeSet<String>) -> bool {
  if mentions_contract(expression, names) {
    return true;
  }
  let mut finder = Identifier { derived, found: false };
  finder.visit_expr(expression);
  finder.found
}

struct Identifier<'a> {
  derived: &'a BTreeSet<String>,
  found:   bool,
}

impl Visit<'_> for Identifier<'_> {
  fn visit_expr_path(&mut self, path: &syn::ExprPath) {
    if path.path.get_ident().is_some_and(|ident| self.derived.contains(&ident.to_string())) {
      self.found = true;
    }
  }
}

fn concrete(expression: &Expr) -> bool {
  let mut finder = Literal { found: false };
  finder.visit_expr(expression);
  finder.found
}

struct Literal {
  found: bool,
}

impl Visit<'_> for Literal {
  fn visit_expr_lit(&mut self, literal: &syn::ExprLit) {
    if matches!(literal.lit, syn::Lit::Str(_)) {
      self.found = true;
    }
  }
}

fn concrete_comparison(expression: &Expr, names: &BTreeSet<&str>, derived: &BTreeSet<String>) -> bool {
  if let Expr::Binary(binary) = expression {
    if matches!(binary.op, BinOp::Eq(_) | BinOp::Ne(_)) {
      if (is_subject(&binary.left, names, derived) && concrete(&binary.right))
        || (is_subject(&binary.right, names, derived) && concrete(&binary.left))
      {
        return true;
      }
    }
  }
  let mut finder = ConcreteBinary { names, derived, found: false };
  finder.visit_expr(expression);
  finder.found
}

struct ConcreteBinary<'a> {
  names:   &'a BTreeSet<&'a str>,
  derived: &'a BTreeSet<String>,
  found:   bool,
}

impl Visit<'_> for ConcreteBinary<'_> {
  fn visit_expr_binary(&mut self, binary: &syn::ExprBinary) {
    if matches!(binary.op, BinOp::Eq(_) | BinOp::Ne(_))
      && ((is_subject(&binary.left, self.names, self.derived) && concrete(&binary.right))
        || (is_subject(&binary.right, self.names, self.derived) && concrete(&binary.left)))
    {
      self.found = true;
    }
    visit::visit_expr_binary(self, binary);
  }
}
