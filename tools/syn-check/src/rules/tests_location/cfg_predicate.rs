use std::collections::BTreeSet;

use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
  Ident, Lit, Meta, Token,
  ext::IdentExt,
  parenthesized,
  parse::{ParseStream, Parser},
  punctuated::Punctuated,
  token,
};

/// The predicate of a `cfg` attribute.
///
/// Each configuration option (`test`, `unix`, `feature = "std"`, ...) is an
/// independent truth value, and `true` and `false` are constants. Only the
/// arguments of `all`, `any` and `not` are read as predicates. A function this
/// does not know, such as `version("1.42")`, and a malformed `not(a, b)` are
/// one opaque option each.
pub(super) enum CfgPredicate {
  ConfigOption(String),
  Constant(bool),
  All(Vec<CfgPredicate>),
  Any(Vec<CfgPredicate>),
  Not(Box<CfgPredicate>),
  /// A `cfg` that mentions `test` but does not read as a predicate. It counts
  /// as depending on `test` and never as holding only in tests, so a form this
  /// reader does not know fails closed.
  Unreadable,
}

impl CfgPredicate {
  /// The predicate of an attribute whose body is `body`, the text between
  /// `#[` and `]`. `None` when the attribute is not a `cfg`.
  pub(super) fn of_attribute_body(body: &str) -> Option<Self> {
    Self::of_cfg(&syn::parse_str::<Meta>(body).ok()?)
  }

  /// The predicate of `cfg(..)`. `None` when `meta` is not a `cfg`, or when
  /// it does not read as a predicate and does not mention `test`.
  pub(super) fn of_cfg(meta: &Meta) -> Option<Self> {
    let Meta::List(list) = meta else {
      return None;
    };
    if !list.path.is_ident("cfg") {
      return None;
    }
    match parse_cfg.parse2(list.tokens.clone()) {
      | Ok(predicate) => Some(predicate),
      | Err(_) if mentions_test(list.tokens.clone()) => Some(Self::Unreadable),
      | Err(_) => None,
    }
  }

  /// Whether the build that runs the tests and a build that does not can
  /// disagree on this predicate, for some setting of the other options.
  ///
  /// `all(test, ..)` holds only in tests, `not(test)` only outside them, and
  /// `any(test, feature = "x")` in tests and in builds with the feature. All
  /// three put code in one build and not in the other.
  pub(super) fn depends_on_test(&self) -> bool {
    if matches!(self, Self::Unreadable) {
      return true;
    }
    self.any_setting(|in_tests, outside_tests| in_tests != outside_tests)
  }

  /// Whether the predicate holds in no build that does not run the tests.
  /// `all(test, ..)` does; `not(test)` and `any(test, ..)` do not.
  pub(super) fn requires_test(&self) -> bool {
    !matches!(self, Self::Unreadable) && !self.any_setting(|_, outside_tests| outside_tests)
  }

  /// Whether `found` is true for some setting of the options other than
  /// `test`. It gets the value of the predicate with `test` on and with it off.
  fn any_setting(&self, found: impl Fn(bool, bool) -> bool) -> bool {
    let mut others = BTreeSet::new();
    self.collect_options(&mut others);
    others.remove("test");
    let others: Vec<&str> = others.iter().map(String::as_str).collect();
    (0..1_u64 << others.len()).any(|setting| {
      let enabled =
        |option: &str| others.iter().position(|other| *other == option).is_some_and(|bit| (setting >> bit) & 1 == 1);
      found(self.holds(&|option: &str| option == "test" || enabled(option)), self.holds(&enabled))
    })
  }

  fn holds(&self, enabled: &dyn Fn(&str) -> bool) -> bool {
    match self {
      | Self::ConfigOption(option) => enabled(option),
      | Self::Constant(value) => *value,
      | Self::Unreadable => false,
      | Self::All(predicates) => predicates.iter().all(|predicate| predicate.holds(enabled)),
      | Self::Any(predicates) => predicates.iter().any(|predicate| predicate.holds(enabled)),
      | Self::Not(predicate) => !predicate.holds(enabled),
    }
  }

  fn collect_options(&self, options: &mut BTreeSet<String>) {
    match self {
      | Self::ConfigOption(option) => {
        options.insert(option.clone());
      },
      | Self::All(predicates) | Self::Any(predicates) => {
        predicates.iter().for_each(|predicate| predicate.collect_options(options));
      },
      | Self::Not(predicate) => predicate.collect_options(options),
      | Self::Constant(_) | Self::Unreadable => {},
    }
  }
}

/// The one predicate of `cfg(..)`, with an optional trailing comma.
fn parse_cfg(input: ParseStream<'_>) -> syn::Result<CfgPredicate> {
  let predicate = parse_predicate(input)?;
  if !input.is_empty() {
    input.parse::<Token![,]>()?;
  }
  Ok(predicate)
}

/// A name, `name = "literal"`, or `name(predicate, ..)`. Keywords are names
/// too, so `true` and `false` read as the constants.
fn parse_predicate(input: ParseStream<'_>) -> syn::Result<CfgPredicate> {
  let name = input.call(Ident::parse_any)?.to_string();
  if input.peek(token::Paren) {
    let content;
    parenthesized!(content in input);
    if !matches!(name.as_str(), "all" | "any" | "not") {
      // An unknown function, such as `version("1.42")` of `cfg_version`, is
      // one opaque option. Its arguments need not be predicates.
      let arguments = content.parse::<TokenStream>()?;
      return Ok(CfgPredicate::ConfigOption(format!("{name}({arguments})")));
    }
    let text = format!("{name}({})", content.fork().parse::<TokenStream>()?);
    let mut arguments: Vec<CfgPredicate> =
      Punctuated::<CfgPredicate, Token![,]>::parse_terminated_with(&content, parse_predicate)?.into_iter().collect();
    return Ok(match name.as_str() {
      | "all" => CfgPredicate::All(arguments),
      | "any" => CfgPredicate::Any(arguments),
      | _ if arguments.len() == 1 => CfgPredicate::Not(Box::new(arguments.remove(0))),
      | _ => CfgPredicate::ConfigOption(text),
    });
  }
  if input.peek(Token![=]) {
    input.parse::<Token![=]>()?;
    let value: Lit = input.parse()?;
    return Ok(CfgPredicate::ConfigOption(format!("{name} = {}", value.to_token_stream())));
  }
  Ok(match name.as_str() {
    | "true" => CfgPredicate::Constant(true),
    | "false" => CfgPredicate::Constant(false),
    | _ => CfgPredicate::ConfigOption(name),
  })
}

/// Whether `tokens` contain the name `test` anywhere.
fn mentions_test(tokens: TokenStream) -> bool {
  tokens.into_iter().any(|token| match token {
    | TokenTree::Ident(ident) => ident == "test",
    | TokenTree::Group(group) => mentions_test(group.stream()),
    | _ => false,
  })
}
