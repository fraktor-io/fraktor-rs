// SPDX-License-Identifier: Apache-2.0
//! `testkit-assertion-drop`: a test kit holds user values in a guard while an assertion can fail.
//! The reasons, the tables and the limits are in `notes/testkit-assertion-drop.md`.
use std::path::Path;

use syn::{
  Block, FnArg, Ident, ImplItem, ItemFn, ItemImpl, ItemTrait, Pat, PatType, ReturnType, Signature, TraitItem, Type,
  Visibility,
  visit::{self, Visit},
};

use crate::{
  ast,
  check_context::CheckContext,
  cohesion::checkout_root,
  paths,
  rule::Rule,
  rules::{
    body_uses::Body,
    drop_isolated_field::{GUARDS, TypeParams, bound_names, held_types, is_one_of, type_arguments},
  },
  sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "testkit-assertion-drop";

/// How the functions are named that compare a value the test passes in, and those that collect several values.
const EXPECTATIONS: [&str; 3] = ["expect_", "receive_", "request_next"];
const COLLECTORS: [&str; 3] = ["expect_", "receive", "fish_"];

pub(crate) struct TestkitAssertionDrop;

impl Rule for TestkitAssertionDrop {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Keep the values of the user in a guard while the function can panic (`fraktor_actor_kernel::kernel`): return `DropOneByOne<Option<..>>` or `DropOneByOne<Vec<..>>` from an internal method that takes values, start the body with `let expected = UserValue::new(expected);` (`DropOneByOne(Vec::from_iter(expected))` for an iterator), and collect into `DropOneByOne(Vec::new())`. A public method hands the plain value to its caller with `into_inner()`."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let absolute = cx.workspace.canonical_key(file.path());
    let is_in_scope = absolute.strip_prefix(checkout_root(&absolute)).is_ok_and(is_testkit_source);
    if let Some(ast) = file.ast().filter(|_| is_in_scope) {
      Functions { sink }.visit_file(ast);
    }
  }
}

/// `crates/<group>/<role>/src/**` of a test kit or a compatibility kit, without tests.
fn is_testkit_source(path: &Path) -> bool {
  let parts: Vec<_> = path.iter().filter_map(|part| part.to_str()).collect();
  let is_testkit = |group: &str| ["-testkit", "-testkit-typed", "-tck"].iter().any(|kind| group.ends_with(kind));
  matches!(parts[..], ["crates", group, _, "src", _, ..] if is_testkit(group))
    && paths::is_production_crate_source(path)
}

struct Functions<'a> {
  sink: &'a mut Sink,
}

impl Functions<'_> {
  /// Checks one function with a body. `vis` is `None` where a trait decides who can call it and what it returns.
  fn check(&mut self, scope: &TypeParams<'_>, vis: Option<&Visibility>, sig: &Signature, block: &Block) {
    let name = sig.ident.to_string();
    let is_named = |prefixes: &[&str]| prefixes.iter().any(|prefix| name.starts_with(prefix));
    let hands_out = |containers: &[&str]| match &sig.output {
      | ReturnType::Type(_, ty) => is_one_of(ty, containers) && scope.holds_payload(ty),
      | ReturnType::Default => false,
    };
    let is_pub = vis.is_some_and(|vis| matches!(vis, Visibility::Public(_)));
    if vis.is_some() && !is_pub && sig.receiver().is_some() && hands_out(&["Option", "Vec"]) {
      self.report(&sig.ident, format!("`{name}` hands out user values outside `DropOneByOne`"));
    }
    let body = Body::of(block);
    if !body.panics {
      return;
    }
    if is_named(&EXPECTATIONS) {
      for param in sig.inputs.iter().filter_map(|input| by_value(input, scope)) {
        self.check_expected(&name, param, &body);
      }
    }
    if is_pub && is_named(&COLLECTORS) && hands_out(&["Vec"]) && !body.isolates {
      self.report(&sig.ident, format!("`{name}` collects user values outside `DropOneByOne` and can panic"));
    }
  }

  fn check_expected(&mut self, function: &str, param: &PatType, body: &Body) {
    let name = match &*param.pat {
      | Pat::Ident(pat) => pat.ident.to_string(),
      | _ => "_".to_string(),
    };
    // Without any use the value drops at the end of the function, also while a panic unwinds.
    if !body.is_guarded_first(&name) {
      let problem = "does not go into `UserValue::new` or `DropOneByOne` first";
      self.sink.report(ast::start(&param.pat), format!("`{name}` of `{function}` {problem}, and the body can panic"));
    }
  }

  fn report(&mut self, name: &Ident, message: String) {
    self.sink.report(ast::start(name), message);
  }
}

impl<'ast> Visit<'ast> for Functions<'_> {
  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    self.check(&TypeParams::of([&item.sig.generics]), Some(&item.vis), &item.sig, &item.block);
    visit::visit_item_fn(self, item);
  }

  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    for function in &item.items {
      if let ImplItem::Fn(function) = function {
        let scope = TypeParams::of([&item.generics, &function.sig.generics]);
        let vis = item.trait_.is_none().then_some(&function.vis);
        self.check(&scope, vis, &function.sig, &function.block);
      }
    }
    visit::visit_item_impl(self, item);
  }

  fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
    for function in &item.items {
      if let TraitItem::Fn(function) = function
        && let Some(block) = &function.default
      {
        self.check(&TypeParams::of([&item.generics, &function.sig.generics]), None, &function.sig, block);
      }
    }
    visit::visit_item_trait(self, item);
  }
}

/// A parameter that owns a value of a type parameter, or `impl IntoIterator` over such values.
fn by_value<'a>(input: &'a FnArg, scope: &TypeParams<'_>) -> Option<&'a PatType> {
  let FnArg::Typed(param) = input else { return None };
  let owns = match &*param.ty {
    | Type::ImplTrait(ty) => bound_names(&ty.bounds)
      .filter(|bound| bound.ident == "IntoIterator")
      .flat_map(type_arguments)
      .any(|item| names_param(item, scope)),
    | ty => is_param(ty, scope),
  };
  owns.then_some(param)
}

fn is_param(ty: &Type, scope: &TypeParams<'_>) -> bool {
  matches!(ty, Type::Path(ty) if ty.path.get_ident().is_some_and(|name| scope.contains(name)))
}

fn names_param(ty: &Type, scope: &TypeParams<'_>) -> bool {
  is_param(ty, scope) || !is_one_of(ty, &GUARDS) && held_types(ty).into_iter().any(|held| names_param(held, scope))
}
