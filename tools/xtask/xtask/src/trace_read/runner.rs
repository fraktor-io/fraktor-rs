// SPDX-License-Identifier: Apache-2.0
//! Resolve the second argument of run_test without treating unrelated fields as paths.
use syn::{Expr, ExprCall, ExprLit, ExprStruct, ItemConst, Lit, LitStr, Member, Stmt, Type};
use trace_read_domain::{configured_read, ConfigKind, SpecSource};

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
    | Expr::MethodCall(m) if m.method == "to_string" && m.args.is_empty() => &m.receiver,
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

impl Scan<'_> {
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
