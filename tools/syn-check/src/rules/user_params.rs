// SPDX-License-Identifier: Apache-2.0
//! The functions of a file and the parameters that own a value of the user, for the drop isolation rules.
use syn::{
  Block, File, FnArg, GenericParam, Generics, Ident, ImplItem, ItemFn, ItemImpl, ItemTrait, Pat, PatType, Receiver,
  Signature, Token, TraitItem, Type, TypeParamBound, WherePredicate,
  punctuated::Punctuated,
  visit::{self, Visit},
};

use crate::rules::drop_isolated_field::{GUARDS, TypeParams, bound_names, held_types, is_one_of, type_arguments};

/// Traits whose `impl Trait` is code of the user, or hands out values of the user.
const CODE: [&str; 4] = ["Fn", "FnMut", "FnOnce", "Future"];
const ITERATORS: [&str; 2] = ["IntoIterator", "Iterator"];

/// The traits of a function of the user.
pub(super) const FUNCTIONS: [&str; 3] = ["Fn", "FnMut", "FnOnce"];

/// A type parameter with one of these bounds is a plain value: it has no `Drop`, or stands for a text or a number.
const PLAIN_BOUNDS: [&str; 4] = ["Copy", "Into", "AsRef", "TryInto"];

/// One function with a body.
pub(super) struct Function<'a> {
  /// The generics of the function and of the block around it.
  generics: Vec<&'a Generics>,
  /// What `Self` is in an `impl`.
  pub(super) self_ty: Option<&'a Type>,
  pub(super) sig: &'a Signature,
  pub(super) block: &'a Block,
}

impl<'a> Function<'a> {
  /// Calls `check` with each function in `file` that has a body.
  pub(super) fn each(file: &'a File, check: impl FnMut(&Function<'a>)) {
    Functions { check }.visit_file(file);
  }

  /// Whether a type parameter in scope has one of `bounds`.
  pub(super) fn has_param_bounded_by(&self, bounds: &[&str]) -> bool {
    self.type_params().any(|name| self.is_bounded(name, bounds))
  }

  /// The names of the type parameters in scope.
  pub(super) fn type_params(&self) -> impl Iterator<Item = &'a Ident> {
    self.generics.iter().flat_map(|generics| generics.type_params()).map(|param| &param.ident)
  }

  /// The type parameters in scope that may stand for a value of the user.
  pub(super) fn scope(&self) -> TypeParams<'a> {
    TypeParams::of(self.generics.iter().copied()).without(|name| self.is_bounded(name, &PLAIN_BOUNDS))
  }

  /// The type parameters in scope whose `Clone` may run code of the user. A conversion bound says nothing about it.
  pub(super) fn cloneable(&self) -> TypeParams<'a> {
    TypeParams::of(self.generics.iter().copied()).without(|name| self.is_bounded(name, &["Copy"]))
  }

  /// The `self` that the function takes by value, also in a pointer such as `Box<Self>`.
  pub(super) fn owned_receiver(&self) -> Option<&'a Receiver> {
    let is_reference = |ty: &Type| matches!(ty, Type::Reference(_));
    self.sig.receiver().filter(|receiver| {
      let is_pinned = is_one_of(&receiver.ty, &["Pin"]) && held_types(&receiver.ty).into_iter().any(is_reference);
      !is_reference(&receiver.ty) && !is_pinned
    })
  }

  /// The parameters whose written type owns a user value outside a guard.
  pub(super) fn user_params(&self) -> impl Iterator<Item = &'a PatType> {
    let scope = self.scope();
    self.typed_params().filter(move |param| is_owned(&param.ty, &scope))
  }

  /// The parameters whose written type is a guard of a user value, such as `UserValue<Message>`.
  pub(super) fn guarded_params(&self) -> impl Iterator<Item = &'a PatType> {
    let scope = self.scope();
    self.typed_params().filter(move |param| {
      is_one_of(&param.ty, &GUARDS) && held_types(&param.ty).into_iter().any(|held| scope.holds_payload(held))
    })
  }

  /// The parameters with a written type, whatever they own.
  pub(super) fn typed_params(&self) -> impl Iterator<Item = &'a PatType> {
    self.sig.inputs.iter().filter_map(|input| match input {
      | FnArg::Typed(param) => Some(param),
      | FnArg::Receiver(_) => None,
    })
  }

  pub(super) fn is_bounded(&self, name: &Ident, bounds: &[&str]) -> bool {
    self.generics.iter().any(|generics| is_bounded(generics, name, bounds))
  }
}

/// The name of a parameter, or `_` for another pattern.
pub(super) fn param_name(param: &PatType) -> String {
  match &*param.pat {
    | Pat::Ident(pat) => pat.ident.to_string(),
    | _ => "_".to_string(),
  }
}

/// Whether `bounds` name a function of the user. One that is `Copy` has no `Drop`.
pub(super) fn names_function(bounds: &Punctuated<TypeParamBound, Token![+]>) -> bool {
  !is_copy(bounds) && bound_names(bounds).any(|bound| FUNCTIONS.iter().any(|function| bound.ident == function))
}

fn is_copy(bounds: &Punctuated<TypeParamBound, Token![+]>) -> bool {
  bound_names(bounds).any(|bound| bound.ident == "Copy")
}

/// Whether the type parameter `name` has one of `bounds`, behind the parameter or in the `where` clause.
pub(super) fn is_bounded(generics: &Generics, name: &Ident, bounds: &[&str]) -> bool {
  let names_one = |written: &Punctuated<TypeParamBound, Token![+]>| {
    bound_names(written).any(|bound| bounds.iter().any(|known| bound.ident == known))
  };
  generics
    .params
    .iter()
    .any(|param| matches!(param, GenericParam::Type(ty) if ty.ident == *name && names_one(&ty.bounds)))
    || generics.where_clause.iter().flat_map(|clause| &clause.predicates).any(|predicate| match predicate {
      | WherePredicate::Type(predicate) => {
        matches!(&predicate.bounded_ty, Type::Path(ty) if ty.path.is_ident(name)) && names_one(&predicate.bounds)
      },
      | _ => false,
    })
}

/// Whether `ty`, the written type of a parameter, owns a user value outside a guard.
pub(super) fn is_owned(ty: &Type, scope: &TypeParams<'_>) -> bool {
  match ty {
    | Type::ImplTrait(ty) if is_copy(&ty.bounds) => false,
    | Type::ImplTrait(ty) => bound_names(&ty.bounds).any(|bound| {
      CODE.iter().any(|code| bound.ident == code)
        || ITERATORS.iter().any(|iterator| bound.ident == iterator)
          && type_arguments(bound).into_iter().any(|item| scope.holds_payload(item))
    }),
    | ty => scope.holds_payload(ty),
  }
}

struct Functions<F> {
  check: F,
}

impl<'ast, F: FnMut(&Function<'ast>)> Visit<'ast> for Functions<F> {
  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    (self.check)(&Function { generics: vec![&item.sig.generics], self_ty: None, sig: &item.sig, block: &item.block });
    visit::visit_item_fn(self, item);
  }

  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    for function in &item.items {
      if let ImplItem::Fn(function) = function {
        let generics = vec![&item.generics, &function.sig.generics];
        let self_ty = Some(&*item.self_ty);
        (self.check)(&Function { generics, self_ty, sig: &function.sig, block: &function.block });
      }
    }
    visit::visit_item_impl(self, item);
  }

  fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
    for function in &item.items {
      if let TraitItem::Fn(function) = function
        && let Some(block) = &function.default
      {
        let generics = vec![&item.generics, &function.sig.generics];
        (self.check)(&Function { generics, self_ty: None, sig: &function.sig, block });
      }
    }
    visit::visit_item_trait(self, item);
  }
}
