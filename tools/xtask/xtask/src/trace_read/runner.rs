// SPDX-License-Identifier: Apache-2.0
//! Resolve the second argument of run_test without treating unrelated fields as paths.
use syn::{visit::Visit, Expr, ExprCall, ExprLit, ExprStruct, ItemConst, Lit, LitStr, Member, Stmt, Type};
use trace_read_domain::{
  builtin_macro, configured_read, imported_read, mutant_read, resolve, runner_call, Condition, ConfigKind, Context,
  SpecSource,
};

use super::{reach, Macros, Scan, Scope};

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

fn field<'a>(expr: &'a ExprStruct, name: &str, imported: bool) -> Option<&'a Expr> {
  let mut fields = expr.fields.iter().filter(|f| matches!(&f.member, Member::Named(id) if id == name));
  if !imported {
    return fields.next().map(|f| &f.expr);
  }
  let mut candidates = fields.filter(|f| reach::cfg(&f.attrs) != Condition::Never);
  let only = candidates.next()?;
  (candidates.next().is_none()
    && reach::cfg(&only.attrs) == Condition::Always
    && reach::cfg(reach::expr_attrs(&only.expr)) == Condition::Always)
    .then_some(&only.expr)
}

fn spec_value(expr: &Expr) -> &Expr {
  match expr {
    | Expr::MethodCall(m)
      if ["to_string", "to_owned", "into"].iter().any(|name| m.method == name) && m.args.is_empty() =>
    {
      &m.receiver
    },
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

/// `path.to_str().expect(..)` or `path.to_str().unwrap()` names the same file as `path`.
fn path_value(expr: &Expr) -> &Expr {
  let Expr::MethodCall(check) = expr else { return expr };
  let Expr::MethodCall(text) = check.receiver.as_ref() else { return expr };
  let checked =
    (check.method == "expect" && check.args.len() == 1) || (check.method == "unwrap" && check.args.is_empty());
  if checked && text.method == "to_str" && text.args.is_empty() {
    &text.receiver
  } else {
    expr
  }
}

/// The relative path of `Path::new(env!("CARGO_MANIFEST_DIR")).join("<relative>")` with the
/// built-in `env!` (#1428).
fn manifest_join<'a>(expr: &'a Expr, macros: &Macros) -> Option<&'a LitStr> {
  let Expr::MethodCall(join) = expr else { return None };
  let Expr::Call(new) = join.receiver.as_ref() else { return None };
  let Expr::Path(func) = new.func.as_ref() else { return None };
  let mut parts = func.path.segments.iter().rev().map(|s| s.ident.to_string());
  let constructor = matches!(
    (parts.next().as_deref(), parts.next().as_deref()),
    (Some("new"), Some("Path")) | (Some("from"), Some("PathBuf"))
  );
  let [Expr::Macro(env)] = new.args.iter().collect::<Vec<_>>()[..] else { return None };
  let variable = env.mac.parse_body::<LitStr>().ok()?;
  let builtin = env.mac.path.is_ident("env") && builtin_macro(macros.binding(&env.mac.path));
  let [relative] = join.args.iter().collect::<Vec<_>>()[..] else { return None };
  (join.method == "join" && constructor && builtin && variable.value() == "CARGO_MANIFEST_DIR")
    .then(|| literal(relative))
    .flatten()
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
    self.matches_path(expr, &self.locals)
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
    let Some(dest) = write.args.first().and_then(ident) else { return };
    let Some(i) = self.binding(&dest) else { return };
    self.locals[i].copies.remove(&dest);
    let Some(Expr::Call(edit)) = write.args.get(1) else { return };
    if matches!(edit.func.as_ref(), Expr::Path(p) if p.path.is_ident("without_expects"))
      && edit
        .args
        .first()
        .and_then(ident)
        .is_some_and(|name| self.binding(&name).is_some_and(|j| self.locals[j].sources.contains(&name)))
    {
      self.locals[i].copies.insert(dest);
    }
  }

  fn copied_path(expr: &Expr, scopes: &[Scope]) -> bool {
    let Expr::MethodCall(expect) = expr else { return false };
    let Expr::MethodCall(path) = expect.receiver.as_ref() else { return false };
    expect.method == "expect"
      && path.method == "to_str"
      && ident(&path.receiver).is_some_and(|name| {
        scopes.iter().rev().find(|s| s.defines(&name)).is_some_and(|scope| scope.copies.contains(&name))
      })
  }

  pub(super) fn config_matches_target(&self, expr: &Expr) -> bool {
    match expr {
      | Expr::Path(p) => p.path.get_ident().is_some_and(|id| {
        let name = id.to_string();
        self.locals.iter().fold(false, |outer, scope| {
          let binding = scope.configs.get(&name).copied().or_else(|| scope.items.contains_key(&name).then_some(false));
          resolve(outer, binding)
        })
      }),
      | Expr::Call(call) => self.call_config(call),
      | Expr::Struct(config) => self.matches_config(config, &self.locals),
      | _ => false,
    }
  }

  pub(super) fn call_config(&self, call: &ExprCall) -> bool {
    let Expr::Path(path) = call.func.as_ref() else { return false };
    let Some(segment) = path.path.segments.last() else { return false };
    let name = segment.ident.to_string();
    let local = path.path.get_ident().and_then(|_| self.binding(&name));
    let (f, mut scopes) = if let Some(i) = local {
      if self.imported && self.locals[i + 1..].iter().any(|scope| scope.opaque) {
        return false;
      }
      let Some(Some(f)) = self.locals[i].functions.get(&name) else { return false };
      (f, self.locals[..=i].to_vec())
    } else if name == "named_mbt_config"
      && (local.is_none() && path.path.get_ident().is_none() || runner_call(self.index.callee(&name)))
    {
      return !self.imported && call.args.len() == 3 && self.spec_matches(&call.args[0]);
    } else {
      let Some(id) = path.path.get_ident() else { return false };
      if self.imported && self.locals.iter().any(|scope| scope.opaque) {
        return false;
      }
      let Some(Some(f)) = self.index.functions.get(&id.to_string()) else { return false };
      (*f, Vec::new())
    };
    let Some((Stmt::Expr(Expr::Struct(config), None), prefix)) = f.block.stmts.split_last() else { return false };
    if !prefix.iter().all(|s| matches!(s, Stmt::Item(_))) {
      return false;
    }
    let mut scope = Scope::block(&f.block, self.macros(), self.imported);
    scope.visit_signature(&f.sig);
    scope.specs = self.matching_params(&f.sig, &call.args);
    scopes.push(scope);
    self.matches_config(config, &scopes)
  }

  fn matches_config(&self, config: &ExprStruct, scopes: &[Scope]) -> bool {
    let Some(Expr::Struct(generator)) = field(config, "gen_config", self.imported) else { return false };
    let Some(spec) = field(generator, "spec", self.imported) else { return false };
    let Some(runner) = config.path.segments.last() else { return false };
    let Some(kind) = generator.path.segments.last() else { return false };
    let runner = match runner.ident.to_string().as_str() {
      | "TestRunner" => ConfigKind::Test,
      | "Config" => ConfigKind::Run,
      | _ => ConfigKind::Other,
    };
    let kind = match kind.ident.to_string().as_str() {
      | "TestConfig" => ConfigKind::Test,
      | "RunConfig" => ConfigKind::Run,
      | _ => ConfigKind::Other,
    };
    let value = spec_value(spec);
    if !self.imported && matches!((runner, kind), (ConfigKind::Run, ConfigKind::Test)) {
      let derived = Self::copied_path(value, scopes);
      return mutant_read(self.context, self.index.negative, derived);
    }
    let value = path_value(value);
    let source = match value {
      | Expr::Path(_) => SpecSource::ConstStr,
      | Expr::Lit(_) => SpecSource::Literal,
      | _ if self.manifest_path(value, self.macros()).is_some() => SpecSource::Literal,
      | Expr::Call(_) if self.returned_path(value, scopes).is_some() => SpecSource::ConstStr,
      | _ => SpecSource::Other,
    };
    let same = self.matches_path(value, scopes);
    if self.imported {
      let imported = config.path.get_ident().is_some_and(|id| {
        let name = id.to_string();
        self.index.runner_configs.contains(&name) && !scopes.iter().any(|scope| scope.defines(&name))
      });
      return imported_read(self.context, imported, kind, source, same);
    }
    configured_read(self.context, runner, kind, source, same)
  }

  /// A `CARGO_MANIFEST_DIR` join names a file relative to the manifest directory, which is the base
  /// of a quint-connect registration only.
  fn manifest_path<'a>(&self, expr: &'a Expr, macros: &Macros) -> Option<&'a LitStr> {
    manifest_join(expr, macros).filter(|_| self.context == Context::Quint)
  }

  /// The path a file-level function without parameters returns as its only expression, such as
  /// `fn design_spec() -> PathBuf { Path::new(env!("CARGO_MANIFEST_DIR")).join("..") }`.
  fn returned_path(&self, expr: &Expr, scopes: &[Scope]) -> Option<&LitStr> {
    let Expr::Call(call) = expr else { return None };
    let Expr::Path(func) = call.func.as_ref() else { return None };
    let name = func.path.get_ident()?.to_string();
    if !call.args.is_empty() || scopes.iter().any(|scope| scope.defines(&name)) {
      return None;
    }
    let f = (*self.index.functions.get(&name)?)?;
    let [Stmt::Expr(tail, None)] = &f.block.stmts[..] else { return None };
    if !f.sig.inputs.is_empty() {
      return None;
    }
    literal(tail).or_else(|| self.manifest_path(tail, &self.index.macros_at(&name)))
  }

  fn matches_path(&self, expr: &Expr, scopes: &[Scope]) -> bool {
    let expr = match path_value(expr) {
      | Expr::Reference(reference) => path_value(&reference.expr),
      | other => other,
    };
    let written = literal(expr).or_else(|| self.manifest_path(expr, self.macros()));
    if let Some(path) = written.or_else(|| self.returned_path(expr, scopes)) {
      return self.same_path(path);
    }
    let Some(name) = ident(expr) else { return false };
    let module = self.index.bindings.get(&name).and_then(|v| v.as_ref()?.1).is_some_and(|p| self.same_path(p));
    scopes.iter().fold(module, |outer, scope| {
      // On the imported route, a glob or an unreadable statement in this scope may hide every outer
      // definition of the name.
      let outer = outer && !(self.imported && scope.opaque);
      let binding = if scope.specs.contains(&name) {
        Some(true)
      } else if scope.configs.contains_key(&name) {
        Some(false)
      } else {
        scope.items.get(&name).map(|_| scope.strings.get(&name).is_some_and(|p| self.same_path(p)))
      };
      resolve(outer, binding)
    })
  }
}
