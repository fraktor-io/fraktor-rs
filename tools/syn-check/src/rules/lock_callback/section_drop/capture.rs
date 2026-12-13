use std::collections::BTreeSet;

use syn::{Block, Expr, ExprCall, ExprClosure, ExprMethodCall, Pat, Stmt, Type};

use super::{BORROWING_RECEIVER_METHODS, PRESERVING_METHODS, ReturnSlots, is_wildcard_place_read};
use crate::rules::lock_callback::{
  FnBody,
  fn_context::FnContext,
  user_call::{FieldUse, strip_parens},
};

/// Returns true when `receiver.with(...)` resolves to a same-file `with`
/// method whose body only invokes its own closure parameter directly without
/// calling any lock or helper function (for example `Runner::with`).
use syn::visit;
use syn::visit::Visit;
pub(super) fn is_known_non_locking_with(receiver: &Expr, receiver_fields: &[FieldUse], cx: &FnContext<'_>) -> bool {
  let Some(receiver_id) = receiver_struct_id(receiver, receiver_fields, cx) else {
    return false;
  };
  let bodies: Vec<&FnBody> = cx
    .fn_bodies("with")
    .iter()
    .filter(|body| {
      body.owner_path.as_ref().and_then(|path| cx.resolve_struct(&body.scope, path)).is_some_and(|id| id == receiver_id)
    })
    .collect();
  if bodies.is_empty() {
    return false;
  }
  bodies.iter().all(|body| is_direct_closure_only_body(&body.body, &body.params))
}

fn receiver_struct_id(receiver: &Expr, receiver_fields: &[FieldUse], cx: &FnContext<'_>) -> Option<String> {
  if let Some(field) = receiver_fields.first() {
    let mut found: Option<String> = None;
    for decl in cx.owned_fields() {
      if decl.name != field.name || (field.on_self && cx.self_struct() != Some(decl.owner.as_str())) {
        continue;
      }
      let path = outer_type_path(&decl.ty)?;
      let id = cx.resolve_struct(cx.struct_scope(&decl.owner), path)?;
      match &found {
        | None => found = Some(id),
        | Some(existing) if existing == &id => {},
        | Some(_) => return None,
      }
    }
    return found;
  }
  if let Expr::Path(path) = strip_parens(receiver)
    && let Some(ident) = path.path.get_ident()
  {
    let name = ident.to_string();
    if name == "self" {
      return cx.self_struct().map(ToString::to_string);
    }
    for (param, ty) in cx.fn_params() {
      if param == &name {
        let ty_path = outer_type_path(ty)?;
        return cx.resolve_struct(cx.scope(), ty_path);
      }
    }
  }
  None
}

fn outer_type_path(ty: &Type) -> Option<&syn::Path> {
  match ty {
    | Type::Reference(reference) => outer_type_path(&reference.elem),
    | Type::Paren(paren) => outer_type_path(&paren.elem),
    | Type::Group(group) => outer_type_path(&group.elem),
    | Type::Path(path) if path.qself.is_none() => Some(&path.path),
    | _ => None,
  }
}

/// Returns true only when every call inside `block` is a direct invocation of
/// one of `params` (e.g. `f(&mut ())`), with no method calls, helper calls, or
/// placeholder macros.
fn is_direct_closure_only_body(block: &Block, params: &[Option<String>]) -> bool {
  let allowed: BTreeSet<&str> = params.iter().filter_map(Option::as_deref).collect();
  struct DirectOnly<'a> {
    allowed: &'a BTreeSet<&'a str>,
    other_call: bool,
  }
  impl<'ast> Visit<'ast> for DirectOnly<'_> {
    fn visit_expr_method_call(&mut self, _call: &'ast ExprMethodCall) {
      self.other_call = true;
    }

    fn visit_expr_call(&mut self, call: &'ast ExprCall) {
      let is_param_call = matches!(
        strip_parens(&call.func),
        Expr::Path(path) if path.path.get_ident().is_some_and(|ident| self.allowed.contains(ident.to_string().as_str()))
      );
      if !is_param_call {
        self.other_call = true;
      }
      visit::visit_expr_call(self, call);
    }

    fn visit_macro(&mut self, _mac: &'ast syn::Macro) {
      self.other_call = true;
    }
  }
  let mut finder = DirectOnly { allowed: &allowed, other_call: false };
  Visit::visit_block(&mut finder, block);
  !finder.other_call
}

/// Returns the originating parameter if `expr` transfers ownership of a
/// tracked value into its result (e.g. `Box::new(callback)`, `Some(callback)`),
/// excluding calls that invoke the closure (`callback()`) and combinators that
/// discard the variant carrying it (`Err(callback).ok()`).
pub(super) fn expr_carries_param(expr: &Expr, resolve: &dyn Fn(&str) -> Option<String>) -> Option<String> {
  expr_carries_param_slots(expr, resolve).map(|(origin, _)| origin)
}

fn expr_carries_param_slots(expr: &Expr, resolve: &dyn Fn(&str) -> Option<String>) -> Option<(String, ReturnSlots)> {
  match strip_parens(expr) {
    | Expr::Path(path) => resolve(&path.path.get_ident()?.to_string()).map(|o| (o, ReturnSlots::OTHER)),
    | Expr::Cast(cast) => expr_carries_param_slots(&cast.expr, resolve),
    | Expr::Try(expr_try) => {
      let (origin, slots) = expr_carries_param_slots(&expr_try.expr, resolve)?;
      if slots.ok || slots.other { Some((origin, ReturnSlots::OTHER)) } else { None }
    },
    | Expr::Tuple(tuple) => {
      tuple.elems.iter().find_map(|elem| expr_carries_param_slots(elem, resolve)).map(|(o, _)| (o, ReturnSlots::OTHER))
    },
    | Expr::Array(array) => {
      array.elems.iter().find_map(|elem| expr_carries_param_slots(elem, resolve)).map(|(o, _)| (o, ReturnSlots::OTHER))
    },
    | Expr::Struct(expr_struct) => expr_struct
      .fields
      .iter()
      .map(|field| &field.expr)
      .chain(expr_struct.rest.as_deref())
      .find_map(|elem| expr_carries_param_slots(elem, resolve))
      .map(|(o, _)| (o, ReturnSlots::OTHER)),
    | Expr::Call(call) => {
      let callee = call_last_ident(call)?;
      if callee == "Ok" {
        return call
          .args
          .iter()
          .find_map(|arg| expr_carries_param_slots(arg, resolve))
          .map(|(o, _)| (o, ReturnSlots::OK));
      }
      if callee == "Err" {
        return call
          .args
          .iter()
          .find_map(|arg| expr_carries_param_slots(arg, resolve))
          .map(|(o, _)| (o, ReturnSlots::ERR));
      }
      if is_wrapper_callee(&callee) {
        call.args.iter().find_map(|arg| expr_carries_param_slots(arg, resolve)).map(|(o, _)| (o, ReturnSlots::OTHER))
      } else {
        None
      }
    },
    | Expr::MethodCall(call) => {
      let method = call.method.to_string();
      let (origin, slots) = expr_carries_param_slots(&call.receiver, resolve)?;
      match method.as_str() {
        | "ok" => (slots.ok || slots.other).then_some((origin, ReturnSlots::OTHER)),
        | "err" => (slots.err || slots.other).then_some((origin, ReturnSlots::OTHER)),
        | _ if PRESERVING_METHODS.contains(&method.as_str()) => Some((origin, ReturnSlots::OTHER)),
        | _ => None,
      }
    },
    | Expr::Block(block) => block_tail(&block.block).and_then(|tail| expr_carries_param_slots(tail, resolve)),
    | Expr::Unsafe(block) => block_tail(&block.block).and_then(|tail| expr_carries_param_slots(tail, resolve)),
    | _ => None,
  }
}

fn block_tail(block: &Block) -> Option<&Expr> {
  match block.stmts.last()? {
    | Stmt::Expr(expr, None) => Some(expr),
    | _ => None,
  }
}

/// Returns true when `expr` is a place expression (e.g. `callback`, `s.f`,
/// `*p`, `a[i]`) that `&expr` borrows without creating a temporary value.
pub(super) fn is_place_expr(expr: &Expr) -> bool {
  match strip_parens(expr) {
    | Expr::Path(_) => true,
    | Expr::Field(field) => is_place_expr(&field.base),
    | Expr::Index(index) => is_place_expr(&index.expr),
    | Expr::Unary(unary) if matches!(unary.op, syn::UnOp::Deref(_)) => is_place_expr(&unary.expr),
    | _ => false,
  }
}

pub(super) fn call_last_ident(call: &ExprCall) -> Option<String> {
  let Expr::Path(path) = strip_parens(&call.func) else {
    return None;
  };
  path.path.segments.last().map(|seg| seg.ident.to_string())
}

pub(super) fn is_wrapper_callee(name: &str) -> bool {
  matches!(name, "new" | "from" | "into") || name.starts_with(|c: char| c.is_uppercase())
}

pub(super) fn closure_param_names(closure: &ExprClosure) -> BTreeSet<String> {
  let mut names = BTreeSet::new();
  for input in &closure.inputs {
    collect_pat_names(input, &mut names);
  }
  names
}

pub(super) fn single_pat_ident(pat: &Pat) -> Option<String> {
  match pat {
    | Pat::Ident(ident) => Some(ident.ident.to_string()),
    | Pat::Type(typed) => single_pat_ident(&typed.pat),
    | Pat::TupleStruct(tuple) if tuple.elems.len() == 1 => single_pat_ident(&tuple.elems[0]),
    | _ => None,
  }
}

pub(super) fn remove_pat_names(pat: &Pat, names: &mut BTreeSet<String>) {
  let mut bound = BTreeSet::new();
  collect_pat_names(pat, &mut bound);
  for name in bound {
    names.remove(&name);
  }
}

pub(super) fn collect_pat_names(pat: &Pat, names: &mut BTreeSet<String>) {
  struct Finder<'a>(&'a mut BTreeSet<String>);
  impl<'ast> Visit<'ast> for Finder<'_> {
    fn visit_pat_ident(&mut self, pat: &'ast syn::PatIdent) {
      self.0.insert(pat.ident.to_string());
      visit::visit_pat_ident(self, pat);
    }
  }
  let mut finder = Finder(names);
  Visit::visit_pat(&mut finder, pat);
}

pub(super) fn captures_by_value(expr: &Expr, tracked: &BTreeSet<String>, is_move: bool) -> bool {
  find_used_name(expr, tracked, is_move).is_some()
}

pub(super) fn mentions_any(expr: &Expr, tracked: &BTreeSet<String>) -> bool {
  find_used_name(expr, tracked, true).is_some()
}

pub(super) fn mentions_any_block(block: &Block, tracked: &BTreeSet<String>) -> bool {
  let mut finder = ScopeFinder { tracked: tracked.clone(), include_refs: true, found: None };
  finder.walk_block(block);
  finder.found.is_some()
}

fn find_used_name(expr: &Expr, tracked: &BTreeSet<String>, include_refs: bool) -> Option<String> {
  let mut finder = ScopeFinder { tracked: tracked.clone(), include_refs, found: None };
  Visit::visit_expr(&mut finder, expr);
  finder.found
}

struct ScopeFinder {
  tracked: BTreeSet<String>,
  include_refs: bool,
  found: Option<String>,
}

impl ScopeFinder {
  fn walk_block(&mut self, block: &Block) {
    let saved = self.tracked.clone();
    for stmt in &block.stmts {
      if self.found.is_some() {
        break;
      }
      match stmt {
        | Stmt::Local(local) => {
          if let Some(init) = &local.init {
            if !(!self.include_refs && is_wildcard_place_read(&local.pat, &init.expr)) {
              Visit::visit_expr(self, &init.expr);
            }
            if let Some((_, diverge)) = &init.diverge {
              Visit::visit_expr(self, diverge);
            }
          }
          remove_pat_names(&local.pat, &mut self.tracked);
        },
        | Stmt::Expr(expr, _) => Visit::visit_expr(self, expr),
        | Stmt::Item(_) | Stmt::Macro(_) => {},
      }
    }
    self.tracked = saved;
  }
}

impl<'ast> Visit<'ast> for ScopeFinder {
  fn visit_block(&mut self, block: &'ast Block) {
    self.walk_block(block);
  }

  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    let saved = self.tracked.clone();
    for input in &closure.inputs {
      remove_pat_names(input, &mut self.tracked);
    }
    Visit::visit_expr(self, &closure.body);
    self.tracked = saved;
  }

  fn visit_arm(&mut self, arm: &'ast syn::Arm) {
    let saved = self.tracked.clone();
    remove_pat_names(&arm.pat, &mut self.tracked);
    if let Some((_, guard)) = &arm.guard {
      Visit::visit_expr(self, guard);
    }
    Visit::visit_expr(self, &arm.body);
    self.tracked = saved;
  }

  fn visit_expr_for_loop(&mut self, for_loop: &'ast syn::ExprForLoop) {
    Visit::visit_expr(self, &for_loop.expr);
    let saved = self.tracked.clone();
    remove_pat_names(&for_loop.pat, &mut self.tracked);
    self.walk_block(&for_loop.body);
    self.tracked = saved;
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    if !self.include_refs
      && BORROWING_RECEIVER_METHODS.contains(&call.method.to_string().as_str())
      && matches!(strip_parens(&call.receiver), Expr::Path(path) if path.path.get_ident().is_some())
    {
      for arg in &call.args {
        Visit::visit_expr(self, arg);
      }
      return;
    }
    visit::visit_expr_method_call(self, call);
  }

  fn visit_expr_reference(&mut self, reference: &'ast syn::ExprReference) {
    if self.include_refs || !is_place_expr(&reference.expr) {
      visit::visit_expr_reference(self, reference);
    }
  }

  fn visit_expr_path(&mut self, path: &'ast syn::ExprPath) {
    if self.found.is_none()
      && let Some(ident) = path.path.get_ident()
    {
      let name = ident.to_string();
      if self.tracked.contains(&name) {
        self.found = Some(name);
      }
    }
  }
}
