// SPDX-License-Identifier: Apache-2.0

//! AST-based McCabe Cyclomatic Complexity and Sonar Cognitive Complexity calculator.
//!
//! # Cyclomatic Complexity (McCabe)
//! Each function starts at `1`, and adds `+1` for each:
//! - `if` / `else if` expression
//! - `match` arm unless the pattern is a plain wildcard `_` without a guard
//! - `for`, `while`, `loop` expression
//! - `&&` and `||` binary operator
//! - `?` try operator
//!
//! # Cognitive Complexity (Sonar specification)
//! Each function starts at `0`:
//! - Structural increment (`+1 + nesting`) and `nesting + 1` for body:
//!   `if`, `for`, `while`, `loop`, `match` (once for the entire `match` expression)
//! - Hybrid / flat increment (`+1`, no nesting penalty): `else if`, `else`
//! - Nesting-only (`+0`, `nesting + 1` for body): closures and nested `fn` items
//! - Logical operator sequences: `+1` for each contiguous sequence of identical
//!   `&&` or `||` operators, and `+1` whenever the operator changes
//! - Labeled `break 'lbl` and `continue 'lbl`: `+1`
//! - Direct recursion: free call `f(...)` inside free `fn f`, `Self::m(...)` or
//!   `Type::m(...)` inside `impl Type`, or `self.m(...)` inside `impl Type`: `+1`
//!
//! # Constant expressions outside bodies
//! Array lengths, enum discriminants, and const generic arguments and defaults
//! are scored with their owner: a signature with its function, the type of a
//! `const` or `static` with its initializer, and every other item under its own
//! name. A function, impl, or closure written inside them therefore counts.

use std::path::Path;

use quote::ToTokens;
use syn::{
  BinOp, Block, Expr, ExprBinary, ExprIf, ImplItem, Item, ItemImpl, ItemMod, ItemTrait, Pat, TraitItem,
  visit::{self, Visit},
};

use super::{
  file_analysis::FileAnalysis,
  file_metric::FileMetric,
  function_metric::FunctionMetric,
  scope::{Scope, crate_name_for_path, file_scope, has_cfg_test, has_test_attr},
};
use crate::ast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogicalOp {
  And,
  Or,
}

/// Analyzes one parsed Rust source file and returns its file and function metrics.
///
/// `classify_path` is used for `crate_name` and `prod`/`test` scope detection so
/// absolute paths with ancestor directories like `/tmp/tests/` do not skew
/// classification, while `display_path` is stored in the report.
pub fn analyze_file(display_path: &Path, classify_path: &Path, text: &str, syntax: &syn::File) -> FileAnalysis {
  let crate_name = crate_name_for_path(classify_path);
  let root_scope = file_scope(classify_path, &syntax.attrs);
  let file_metric = FileMetric {
    file: display_path.to_path_buf(),
    crate_name: crate_name.clone(),
    scope: root_scope,
    lines: text.lines().count(),
    sloc: count_sloc(text),
  };

  let mut collector = ItemCollector { path: display_path, crate_name, functions: Vec::new() };
  collector.visit_items(&syntax.items, root_scope, None);

  FileAnalysis { file_metric, functions: collector.functions }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanState {
  Normal,
  String,
  RawString(usize),
}

/// Counts Source Lines of Code (non-blank, non-comment-only lines) in Rust source.
pub fn count_sloc(text: &str) -> usize {
  let mut sloc = 0;
  let mut block_depth: usize = 0;
  let mut state = ScanState::Normal;

  for line in text.lines() {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut has_code = false;

    while i < bytes.len() {
      match state {
        | ScanState::String => {
          has_code = true;
          if bytes[i] == b'\\' {
            i += 2;
          } else {
            if bytes[i] == b'"' {
              state = ScanState::Normal;
            }
            i += 1;
          }
        },
        | ScanState::RawString(hashes) => {
          has_code = true;
          if bytes[i] == b'"' && has_hashes(bytes, i + 1, hashes) {
            state = ScanState::Normal;
            i += 1 + hashes;
          } else {
            i += 1;
          }
        },
        | ScanState::Normal if block_depth > 0 => {
          if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            block_depth += 1;
            i += 2;
          } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
            block_depth -= 1;
            i += 2;
          } else {
            i += 1;
          }
        },
        | ScanState::Normal => {
          if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            break;
          }
          if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            block_depth += 1;
            i += 2;
            continue;
          }
          if let Some((next_i, hashes)) = try_raw_string_start(bytes, i) {
            state = ScanState::RawString(hashes);
            has_code = true;
            i = next_i;
            continue;
          }
          if let Some(next_i) = try_char_literal(line, bytes, i) {
            has_code = true;
            i = next_i;
            continue;
          }
          if bytes[i] == b'"' {
            state = ScanState::String;
            has_code = true;
            i += 1;
            continue;
          }
          if !bytes[i].is_ascii_whitespace() {
            has_code = true;
          }
          i += 1;
        },
      }
    }

    if has_code {
      sloc += 1;
    }
  }
  sloc
}

fn is_ident_continue(b: u8) -> bool {
  b.is_ascii_alphanumeric() || b == b'_'
}

fn has_hashes(bytes: &[u8], start: usize, count: usize) -> bool {
  start + count <= bytes.len() && bytes[start..start + count].iter().all(|&b| b == b'#')
}

fn try_raw_string_start(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
  if i > 0 && is_ident_continue(bytes[i - 1]) {
    return None;
  }
  let mut pos = i;
  if matches!(bytes[pos], b'b' | b'c') && pos + 1 < bytes.len() && bytes[pos + 1] == b'r' {
    pos += 2;
  } else if bytes[pos] == b'r' {
    pos += 1;
  } else {
    return None;
  }
  let hash_start = pos;
  while pos < bytes.len() && bytes[pos] == b'#' {
    pos += 1;
  }
  if pos < bytes.len() && bytes[pos] == b'"' { Some((pos + 1, pos - hash_start)) } else { None }
}

fn try_char_literal(line: &str, bytes: &[u8], i: usize) -> Option<usize> {
  let quote_pos = if bytes[i] == b'\'' {
    i
  } else if bytes[i] == b'b'
    && i + 1 < bytes.len()
    && bytes[i + 1] == b'\''
    && (i == 0 || !is_ident_continue(bytes[i - 1]))
  {
    i + 1
  } else {
    return None;
  };
  let content_start = quote_pos + 1;
  if content_start >= bytes.len() {
    return None;
  }
  if bytes[content_start] == b'\\' {
    let mut pos = content_start + 2;
    while pos < bytes.len() {
      if bytes[pos] == b'\'' {
        return Some(pos + 1);
      }
      pos += 1;
    }
    return None;
  }
  let ch = line[content_start..].chars().next()?;
  let close_pos = content_start + ch.len_utf8();
  if close_pos < bytes.len() && bytes[close_pos] == b'\'' { Some(close_pos + 1) } else { None }
}

struct ItemCollector<'a> {
  path: &'a Path,
  crate_name: String,
  functions: Vec<FunctionMetric>,
}

impl<'a> ItemCollector<'a> {
  fn visit_items(&mut self, items: &[Item], scope: Scope, type_prefix: Option<&str>) {
    for item in items {
      match item {
        | Item::Fn(item_fn) => {
          let fn_scope = effective_fn_scope(scope, &item_fn.attrs);
          let raw_name = item_fn.sig.ident.to_string();
          let name = qualify_name(type_prefix, &raw_name);
          self.record_fn(item_fn, &name, &raw_name, type_prefix, fn_scope, (&item_fn.sig, &item_fn.block));
        },
        | Item::Const(item) => {
          let exprs = initializer_exprs(&item.ty, Some(&item.expr));
          self.record_exprs(item, &item.ident.to_string(), &item.attrs, type_prefix, scope, &exprs)
        },
        | Item::Static(item) => {
          let exprs = initializer_exprs(&item.ty, Some(&item.expr));
          self.record_exprs(item, &item.ident.to_string(), &item.attrs, type_prefix, scope, &exprs)
        },
        | Item::Mod(item_mod) => self.visit_mod(item_mod, scope),
        | Item::Impl(item_impl) => {
          self.record_shell(item, &impl_type_name(item_impl), &item_impl.attrs, scope);
          self.visit_impl(item_impl, scope);
        },
        | Item::Trait(item_trait) => {
          self.record_shell(item, &item_trait.ident.to_string(), &item_trait.attrs, scope);
          self.visit_trait(item_trait, scope);
        },
        | Item::Struct(inner) => self.record_shell(item, &inner.ident.to_string(), &inner.attrs, scope),
        | Item::Enum(inner) => self.record_shell(item, &inner.ident.to_string(), &inner.attrs, scope),
        | Item::Union(inner) => self.record_shell(item, &inner.ident.to_string(), &inner.attrs, scope),
        | Item::Type(inner) => self.record_shell(item, &inner.ident.to_string(), &inner.attrs, scope),
        | Item::TraitAlias(inner) => self.record_shell(item, &inner.ident.to_string(), &inner.attrs, scope),
        | Item::ForeignMod(inner) => self.record_shell(item, "extern", &inner.attrs, scope),
        | _ => {},
      }
    }
  }

  fn visit_mod(&mut self, item_mod: &ItemMod, scope: Scope) {
    let mod_scope = if has_cfg_test(&item_mod.attrs) { Scope::Test } else { scope };
    if let Some((_, items)) = &item_mod.content {
      self.visit_items(items, mod_scope, None);
    }
  }

  fn visit_impl(&mut self, item_impl: &ItemImpl, scope: Scope) {
    let impl_scope = if has_cfg_test(&item_impl.attrs) { Scope::Test } else { scope };
    let prefix = impl_type_name(item_impl);
    for item in &item_impl.items {
      match item {
        | ImplItem::Fn(method) => {
          let fn_scope = effective_fn_scope(impl_scope, &method.attrs);
          let raw_name = method.sig.ident.to_string();
          let name = qualify_name(Some(&prefix), &raw_name);
          self.record_fn(method, &name, &raw_name, Some(&prefix), fn_scope, (&method.sig, &method.block));
        },
        | ImplItem::Const(item) => {
          let exprs = initializer_exprs(&item.ty, Some(&item.expr));
          self.record_exprs(item, &item.ident.to_string(), &item.attrs, Some(&prefix), impl_scope, &exprs)
        },
        | _ => {},
      }
    }
  }

  fn visit_trait(&mut self, item_trait: &ItemTrait, scope: Scope) {
    let trait_scope = if has_cfg_test(&item_trait.attrs) { Scope::Test } else { scope };
    let prefix = item_trait.ident.to_string();
    for item in &item_trait.items {
      if let TraitItem::Const(item) = item
        && let Some((_, expr)) = &item.default
      {
        let exprs = initializer_exprs(&item.ty, Some(expr));
        self.record_exprs(item, &item.ident.to_string(), &item.attrs, Some(&prefix), trait_scope, &exprs);
      }
      if let TraitItem::Fn(method) = item
        && let Some(block) = &method.default
      {
        let fn_scope = effective_fn_scope(trait_scope, &method.attrs);
        let raw_name = method.sig.ident.to_string();
        let name = qualify_name(Some(&prefix), &raw_name);
        self.record_fn(method, &name, &raw_name, Some(&prefix), fn_scope, (&method.sig, block));
      }
    }
  }

  fn record_fn<T: ToTokens>(
    &mut self,
    node: &T,
    display_name: &str,
    ident_name: &str,
    enclosing_type: Option<&str>,
    scope: Scope,
    (sig, block): (&syn::Signature, &Block),
  ) {
    let mut visitor = BodyComplexityVisitor::new(ident_name, enclosing_type);
    let mut shell = ShellExprs::default();
    shell.visit_signature(sig);
    for expr in shell.exprs {
      visitor.visit_expr(expr);
    }
    visitor.visit_block(block);
    let start_line = ast::decl_start(node).line;
    let end_line = ast::end_line(node);
    let lines = end_line.saturating_sub(start_line) + 1;
    self.functions.push(FunctionMetric {
      file: self.path.to_path_buf(),
      line: start_line,
      function: display_name.to_string(),
      crate_name: self.crate_name.clone(),
      scope,
      cyclomatic: visitor.cyclomatic,
      cognitive: visitor.cognitive,
      lines,
    });
  }
}

impl ItemCollector<'_> {
  /// Scores the constant expressions an item holds outside function bodies under the item's name.
  fn record_shell(&mut self, item: &Item, name: &str, attrs: &[syn::Attribute], scope: Scope) {
    let mut shell = ShellExprs::default();
    shell.visit_item(item);
    self.record_exprs(item, name, attrs, None, scope, &shell.exprs);
  }

  /// Scores expressions like a function body, so a function, impl, or closure written
  /// inside them counts. Expressions with no branch are not recorded.
  fn record_exprs<T: ToTokens>(
    &mut self,
    node: &T,
    raw_name: &str,
    attrs: &[syn::Attribute],
    type_prefix: Option<&str>,
    scope: Scope,
    exprs: &[&Expr],
  ) {
    let mut visitor = BodyComplexityVisitor::new(raw_name, type_prefix);
    for expr in exprs {
      visitor.visit_expr(expr);
    }
    if visitor.cyclomatic == 1 && visitor.cognitive == 0 {
      return;
    }
    let start_line = ast::decl_start(node).line;
    self.functions.push(FunctionMetric {
      file: self.path.to_path_buf(),
      line: start_line,
      function: qualify_name(type_prefix, raw_name),
      crate_name: self.crate_name.clone(),
      scope: effective_fn_scope(scope, attrs),
      cyclomatic: visitor.cyclomatic,
      cognitive: visitor.cognitive,
      lines: ast::end_line(node).saturating_sub(start_line) + 1,
    });
  }
}

/// The constant expressions of an item that no function body or initializer holds:
/// array lengths, enum discriminants, and const generic arguments and defaults.
/// Bodies, nested modules, and items recorded on their own are skipped; macros are not expanded.
#[derive(Default)]
struct ShellExprs<'ast> {
  exprs: Vec<&'ast Expr>,
}

impl<'ast> Visit<'ast> for ShellExprs<'ast> {
  fn visit_expr(&mut self, expr: &'ast Expr) {
    self.exprs.push(expr);
  }

  fn visit_block(&mut self, _: &'ast Block) {}

  fn visit_attribute(&mut self, _: &'ast syn::Attribute) {}

  fn visit_item_mod(&mut self, _: &'ast ItemMod) {}

  fn visit_item_fn(&mut self, _: &'ast syn::ItemFn) {}

  fn visit_item_const(&mut self, _: &'ast syn::ItemConst) {}

  fn visit_item_static(&mut self, _: &'ast syn::ItemStatic) {}

  fn visit_impl_item_fn(&mut self, _: &'ast syn::ImplItemFn) {}

  fn visit_impl_item_const(&mut self, _: &'ast syn::ImplItemConst) {}

  fn visit_trait_item_fn(&mut self, method: &'ast syn::TraitItemFn) {
    if method.default.is_none() {
      self.visit_signature(&method.sig);
    }
  }

  fn visit_trait_item_const(&mut self, item: &'ast syn::TraitItemConst) {
    if item.default.is_none() {
      self.visit_type(&item.ty);
    }
  }
}

/// The type's constant expressions followed by the initializer of a `const` or `static`.
fn initializer_exprs<'ast>(ty: &'ast syn::Type, expr: Option<&'ast Expr>) -> Vec<&'ast Expr> {
  let mut shell = ShellExprs::default();
  shell.visit_type(ty);
  shell.exprs.extend(expr);
  shell.exprs
}

fn effective_fn_scope(parent: Scope, attrs: &[syn::Attribute]) -> Scope {
  if parent == Scope::Test || has_cfg_test(attrs) || has_test_attr(attrs) { Scope::Test } else { Scope::Prod }
}

fn qualify_name(prefix: Option<&str>, name: &str) -> String {
  match prefix {
    | Some(p) if !p.is_empty() => format!("{p}::{name}"),
    | _ => name.to_string(),
  }
}

fn impl_type_name(item_impl: &ItemImpl) -> String {
  let raw = item_impl.self_ty.to_token_stream().to_string();
  let compact = raw.split('<').next().unwrap_or(&raw).replace(' ', "");
  compact.rsplit("::").next().unwrap_or(&compact).to_string()
}

struct BodyComplexityVisitor<'a> {
  fn_name: &'a str,
  enclosing_type: Option<&'a str>,
  cyclomatic: usize,
  cognitive: usize,
  nesting: usize,
}

impl<'a> BodyComplexityVisitor<'a> {
  fn new(fn_name: &'a str, enclosing_type: Option<&'a str>) -> Self {
    Self { fn_name, enclosing_type, cyclomatic: 1, cognitive: 0, nesting: 0 }
  }

  fn visit_if(&mut self, expr_if: &ExprIf, is_else_if: bool) {
    self.cyclomatic += 1;
    if is_else_if {
      self.cognitive += 1;
    } else {
      self.cognitive += 1 + self.nesting;
    }

    self.visit_expr(&expr_if.cond);

    self.nesting += 1;
    self.visit_block(&expr_if.then_branch);
    self.nesting -= 1;

    if let Some((_, else_expr)) = &expr_if.else_branch {
      match else_expr.as_ref() {
        | Expr::If(nested_if) => self.visit_if(nested_if, true),
        | other => {
          self.cognitive += 1;
          self.nesting += 1;
          self.visit_expr(other);
          self.nesting -= 1;
        },
      }
    }
  }

  fn visit_logical_binary(&mut self, expr_bin: &ExprBinary) {
    let mut ops = Vec::new();
    let mut leaves = Vec::new();
    flatten_logical_expr(expr_bin, &mut ops, &mut leaves);

    self.cyclomatic += ops.len();
    let mut prev: Option<LogicalOp> = None;
    for op in ops {
      if prev != Some(op) {
        self.cognitive += 1;
        prev = Some(op);
      }
    }

    for leaf in leaves {
      self.visit_expr(leaf);
    }
  }
}

impl<'ast> Visit<'ast> for BodyComplexityVisitor<'_> {
  fn visit_expr(&mut self, expr: &'ast Expr) {
    match expr {
      | Expr::If(expr_if) => self.visit_if(expr_if, false),
      | Expr::ForLoop(expr_for) => {
        self.cyclomatic += 1;
        self.cognitive += 1 + self.nesting;
        self.visit_pat(&expr_for.pat);
        self.visit_expr(&expr_for.expr);
        self.nesting += 1;
        self.visit_block(&expr_for.body);
        self.nesting -= 1;
      },
      | Expr::While(expr_while) => {
        self.cyclomatic += 1;
        self.cognitive += 1 + self.nesting;
        self.visit_expr(&expr_while.cond);
        self.nesting += 1;
        self.visit_block(&expr_while.body);
        self.nesting -= 1;
      },
      | Expr::Loop(expr_loop) => {
        self.cyclomatic += 1;
        self.cognitive += 1 + self.nesting;
        self.nesting += 1;
        self.visit_block(&expr_loop.body);
        self.nesting -= 1;
      },
      | Expr::Match(expr_match) => {
        self.cognitive += 1 + self.nesting;
        self.visit_expr(&expr_match.expr);
        self.nesting += 1;
        for arm in &expr_match.arms {
          let is_unguarded_wildcard = matches!(&arm.pat, Pat::Wild(_)) && arm.guard.is_none();
          if !is_unguarded_wildcard {
            self.cyclomatic += 1;
          }
          self.visit_pat(&arm.pat);
          if let Some((_, guard)) = &arm.guard {
            self.visit_expr(guard);
          }
          self.visit_expr(&arm.body);
        }
        self.nesting -= 1;
      },
      | Expr::Closure(expr_closure) => {
        self.nesting += 1;
        for input in &expr_closure.inputs {
          self.visit_pat(input);
        }
        self.visit_return_type(&expr_closure.output);
        self.visit_expr(&expr_closure.body);
        self.nesting -= 1;
      },
      | Expr::Binary(expr_bin) if logical_op(&expr_bin.op).is_some() => {
        self.visit_logical_binary(expr_bin);
      },
      | Expr::Try(expr_try) => {
        self.cyclomatic += 1;
        self.visit_expr(&expr_try.expr);
      },
      | Expr::Break(expr_break) => {
        if expr_break.label.is_some() {
          self.cognitive += 1;
        }
        if let Some(value) = &expr_break.expr {
          self.visit_expr(value);
        }
      },
      | Expr::Continue(expr_continue) => {
        if expr_continue.label.is_some() {
          self.cognitive += 1;
        }
      },
      | Expr::Call(expr_call) => {
        if is_direct_recursive_call(&expr_call.func, self.fn_name, self.enclosing_type) {
          self.cognitive += 1;
        }
        visit::visit_expr_call(self, expr_call);
      },
      | Expr::MethodCall(expr_method) => {
        if is_direct_recursive_method_call(expr_method, self.fn_name, self.enclosing_type) {
          self.cognitive += 1;
        }
        visit::visit_expr_method_call(self, expr_method);
      },
      | _ => visit::visit_expr(self, expr),
    }
  }

  fn visit_item_fn(&mut self, item_fn: &'ast syn::ItemFn) {
    self.nesting += 1;
    self.visit_signature(&item_fn.sig);
    self.visit_block(&item_fn.block);
    self.nesting -= 1;
  }
}

fn logical_op(op: &BinOp) -> Option<LogicalOp> {
  match op {
    | BinOp::And(_) => Some(LogicalOp::And),
    | BinOp::Or(_) => Some(LogicalOp::Or),
    | _ => None,
  }
}

fn flatten_logical_expr<'ast>(expr_bin: &'ast ExprBinary, ops: &mut Vec<LogicalOp>, leaves: &mut Vec<&'ast Expr>) {
  collect_logical_side(&expr_bin.left, ops, leaves);
  if let Some(op) = logical_op(&expr_bin.op) {
    ops.push(op);
  }
  collect_logical_side(&expr_bin.right, ops, leaves);
}

fn collect_logical_side<'ast>(expr: &'ast Expr, ops: &mut Vec<LogicalOp>, leaves: &mut Vec<&'ast Expr>) {
  match expr {
    | Expr::Binary(bin) if logical_op(&bin.op).is_some() => flatten_logical_expr(bin, ops, leaves),
    | Expr::Paren(paren) => collect_logical_side(&paren.expr, ops, leaves),
    | Expr::Group(group) => collect_logical_side(&group.expr, ops, leaves),
    | other => leaves.push(other),
  }
}

fn is_direct_recursive_call(func: &Expr, fn_name: &str, enclosing_type: Option<&str>) -> bool {
  let Expr::Path(expr_path) = func else {
    return false;
  };
  let segments: Vec<&syn::PathSegment> = expr_path.path.segments.iter().collect();
  let Some(last) = segments.last() else {
    return false;
  };
  if last.ident != fn_name {
    return false;
  }
  match (enclosing_type, segments.len()) {
    | (None, 1) => expr_path.path.leading_colon.is_none(),
    | (Some(ty), n) if n >= 2 => {
      let qualifier = &segments[n - 2].ident;
      qualifier == "Self" || qualifier == ty
    },
    | _ => false,
  }
}

fn is_direct_recursive_method_call(
  expr_method: &syn::ExprMethodCall,
  fn_name: &str,
  enclosing_type: Option<&str>,
) -> bool {
  if enclosing_type.is_none() || expr_method.method != fn_name {
    return false;
  }
  matches!(
    expr_method.receiver.as_ref(),
    Expr::Path(path) if path.path.is_ident("self")
  )
}
