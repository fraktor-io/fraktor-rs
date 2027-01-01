// SPDX-License-Identifier: Apache-2.0
//! `raw-mdc-key-literal`: only `MdcKeys` of the actor domain spells the MDC keys of a logger (#4095).
//! The reasons are in `notes/raw-mdc-key-literal.md`.
use proc_macro2::{TokenStream, TokenTree};
use syn::{
  Attribute, Item, Lit, LitStr, Macro,
  visit::{self, Visit},
};

use crate::{ast, check_context::CheckContext, paths, rule::Rule, sink::Sink, source_file::SourceFile};

/// The file that defines the keys.
const DEFINITION: &str = "crates/actor/domain/src/event/mdc_keys.rs";

/// Each key, and the constant of `MdcKeys` that holds it.
const KEYS: [(&str, &str); 6] = [
  ("pekkoSource", "SOURCE"),
  ("sourceThread", "THREAD"),
  ("pekkoTimestamp", "TIMESTAMP"),
  ("sourceActorSystem", "ACTOR_SYSTEM"),
  ("pekkoAddress", "ADDRESS"),
  ("pekkoUid", "UID"),
];

pub(crate) struct RawMdcKeyLiteral;

impl Rule for RawMdcKeyLiteral {
  fn id(&self) -> &'static str {
    "raw-mdc-key-literal"
  }

  fn help(&self) -> &'static str {
    "Use the constant of `fraktor_actor_domain::event::MdcKeys`. A crate without that dependency reads the entries through `Slf4jMdc` or `Slf4jRecord` of `fraktor_actor_kernel::kernel::actor::logging::slf4j`."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if !paths::is_production_crate_source(file.path()) || file.path().ends_with(DEFINITION) {
      return;
    }
    if let Some(ast) = file.ast()
      && !ast.attrs.iter().any(ast::is_literal_cfg_test)
    {
      Literals { sink }.visit_file(ast);
    }
  }
}

struct Literals<'a> {
  sink: &'a mut Sink,
}

impl Literals<'_> {
  fn literal(&mut self, literal: &LitStr) {
    let value = literal.value();
    if let Some((key, constant)) = KEYS.into_iter().find(|(key, _)| *key == value) {
      self.sink.report(
        literal.span().start().into(),
        format!("`{key}` is the MDC key `MdcKeys::{constant}`, spelled out a second time"),
      );
    }
  }

  /// syn does not parse the body of a macro, so this looks for the string literals among its tokens.
  fn tokens(&mut self, tokens: TokenStream) {
    for token in tokens {
      match token {
        | TokenTree::Group(group) => self.tokens(group.stream()),
        | TokenTree::Literal(literal) => {
          if let Lit::Str(literal) = Lit::new(literal) {
            self.literal(&literal);
          }
        },
        | TokenTree::Ident(_) | TokenTree::Punct(_) => {},
      }
    }
  }
}

impl<'ast> Visit<'ast> for Literals<'_> {
  fn visit_item(&mut self, item: &'ast Item) {
    if !ast::item_attrs(item).iter().any(ast::is_literal_cfg_test) {
      visit::visit_item(self, item);
    }
  }

  /// Doc comments may name a key.
  fn visit_attribute(&mut self, _attribute: &'ast Attribute) {}

  fn visit_lit_str(&mut self, literal: &'ast LitStr) {
    self.literal(literal);
  }

  fn visit_macro(&mut self, item: &'ast Macro) {
    self.tokens(item.tokens.clone());
  }
}
