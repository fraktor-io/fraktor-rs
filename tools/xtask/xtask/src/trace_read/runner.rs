// SPDX-License-Identifier: Apache-2.0
//! Resolve the second argument of run_test without treating unrelated fields as paths.
use syn::{Expr, ExprCall, ExprLit, ExprStruct, ItemConst, Lit, LitStr, Member, Stmt, Type};
use trace_read_domain::{configured_read, mutant_read, ConfigKind, SpecSource};

use super::Scan;

pub(super) fn string_const(item: &ItemConst) -> Option<&LitStr> {
  let Type::Reference(reference) = item.ty.as_ref() else { return None };
  let Type::Path(ty) = reference.elem.as_ref() else { return None };
  if reference.mutability.is_some() || !ty.path.is_ident("str") {
    return None;
  }
  literal(&item.expr)
}

fn literal(expr: &Expr) -> Option<&LitStr> {
  match expr {
    | Expr::Lit(ExprLit { lit: Lit::Str(path), .. }) => Some(path),
    | _ => None,
  }
}

fn field<'a>(expr: &'a ExprStruct, name: &str) -> Option<&'a Expr> {
  expr.fields.iter().find(|field| matches!(&field.member, Member::Named(id) if id == name)).map(|field| &field.expr)
}

fn spec_value(expr: &Expr) -> &Expr {
  match expr {
    | Expr::MethodCall(m) if (m.method == "to_string" || m.method == "into") && m.args.is_empty() => &m.receiver,
    | Expr::Call(c) if c.args.len() == 1 => {
      let Expr::Path(path) = c.func.as_ref() else { return expr };
      let segments = &path.path.segments;
      if segments.len() == 2 && segments[0].ident == "String" && segments[1].ident == "from" {
        &c.args[0]
      } else {
        expr
      }
    },
    | _ => expr,
  }
}

pub(super) fn ident(expr: &Expr) -> Option<String> {
  match expr {
    | Expr::Reference(r) => ident(&r.expr),
    | Expr::Path(p) => p.path.get_ident().map(ToString::to_string),
    | _ => None,
  }
}

impl Scan<'_> {
  pub(super) fn spec_matches(&self, expr: &Expr) -> bool {
    literal(expr).or_else(|| self.const_path(&ident(expr)?, true)).is_some_and(|path| self.same_path(path))
  }

  pub(super) fn reads_original(&self, expr: &Expr) -> bool {
    let Expr::MethodCall(result) = expr else { return false };
    let Expr::Call(read) = result.receiver.as_ref() else { return false };
    let Expr::Path(path) = read.func.as_ref() else { return false };
    let mut parts = path.path.segments.iter().rev();
    result.method == "expect"
      && parts.next().is_some_and(|s| s.ident == "read_to_string")
      && parts.next().is_some_and(|s| s.ident == "fs")
      && read.args.len() == 1
      && self.spec_matches(&read.args[0])
  }

  pub(super) fn track_copy(&mut self, write: &ExprCall) {
    let Some(scope) = self.locals.last_mut() else { return };
    let Some(dest) = write.args.first().and_then(ident) else { return };
    scope.copies.remove(&dest);
    let Some(Expr::Call(edit)) = write.args.get(1) else { return };
    if matches!(edit.func.as_ref(), Expr::Path(p) if p.path.is_ident("without_expects"))
      && edit.args.first().and_then(ident).is_some_and(|name| scope.sources.contains(&name))
    {
      scope.copies.insert(dest);
    }
  }

  fn copied_path(&self, expr: &Expr) -> bool {
    let Expr::MethodCall(expect) = expr else { return false };
    let Expr::MethodCall(path) = expect.receiver.as_ref() else { return false };
    expect.method == "expect"
      && path.method == "to_str"
      && ident(&path.receiver).is_some_and(|name| self.locals.last().is_some_and(|scope| scope.copies.contains(&name)))
  }

  pub(super) fn config_matches_target(&self, expr: &Expr) -> bool {
    match expr {
      | Expr::Path(p) => p
        .path
        .get_ident()
        .and_then(|id| self.locals.iter().rev().find_map(|scope| scope.configs.get(&id.to_string())))
        .copied()
        .unwrap_or(false),
      | Expr::Call(call) => self.returned_config(call).is_some_and(|config| self.matches_config(config, false)),
      | Expr::Struct(config) => self.matches_config(config, true),
      | _ => false,
    }
  }

  fn returned_config(&self, call: &ExprCall) -> Option<&ExprStruct> {
    let Expr::Path(path) = call.func.as_ref() else { return None };
    let name = path.path.get_ident()?.to_string();
    let function = self.index.functions.get(&name)?.as_ref()?;
    match function.block.stmts.last()? {
      | Stmt::Expr(Expr::Struct(config), None) => Some(config),
      | _ => None,
    }
  }

  fn matches_config(&self, config: &ExprStruct, local: bool) -> bool {
    let Some(Expr::Struct(generator)) = field(config, "gen_config") else { return false };
    let Some(spec) = field(generator, "spec") else { return false };
    let runner = match config.path.segments.last().unwrap().ident.to_string().as_str() {
      | "TestRunner" => ConfigKind::Test,
      | "Config" => ConfigKind::Run,
      | _ => ConfigKind::Other,
    };
    let kind = match generator.path.segments.last().unwrap().ident.to_string().as_str() {
      | "TestConfig" => ConfigKind::Test,
      | "RunConfig" => ConfigKind::Run,
      | _ => ConfigKind::Other,
    };
    let value = spec_value(spec);
    if local && matches!((runner, kind), (ConfigKind::Run, ConfigKind::Test)) {
      let derived = self.copied_path(value);
      return mutant_read(self.context, self.index.negative, derived);
    }
    let (source, path) = match value {
      | Expr::Path(p) => {
        (SpecSource::ConstStr, p.path.get_ident().and_then(|id| self.const_path(&id.to_string(), local)))
      },
      | Expr::Lit(_) => (SpecSource::Literal, literal(value)),
      | _ => (SpecSource::Other, None),
    };
    configured_read(self.context, runner, kind, source, path.is_some_and(|p| self.same_path(p)))
  }

  fn const_path(&self, name: &str, local: bool) -> Option<&LitStr> {
    if local {
      for scope in self.locals.iter().rev() {
        if scope.items.contains_key(name) || scope.configs.contains_key(name) {
          return scope.strings.get(name);
        }
      }
    }
    self.index.bindings.get(name)?.as_ref()?.1
  }
}
