//! Syntax helpers shared by the rules.

use proc_macro2::{Delimiter, TokenTree};
use quote::ToTokens;
use syn::{Attribute, Expr, Ident, Item, Meta, MetaList, Stmt, Token, punctuated::Punctuated, spanned::Spanned};

use crate::position::Position;

/// The first token of `node`, outer attributes and doc comments included.
pub fn start<T: ToTokens>(node: &T) -> Position {
  node.span().start().into()
}

/// The position behind the last character of `node`.
pub fn end<T: ToTokens>(node: &T) -> Position {
  node.span().end().into()
}

/// The line of the last token of `node`.
pub fn end_line<T: ToTokens>(node: &T) -> usize {
  node.span().end().line
}

/// The first token of `node` after its outer attributes and doc comments.
///
/// rustc reports an item at this position: the visibility if there is one,
/// otherwise the keyword. The old lints took their line numbers from there.
pub fn decl_start<T: ToTokens>(node: &T) -> Position {
  let mut tokens = node.to_token_stream().into_iter().peekable();
  while let Some(token) = tokens.next() {
    let is_attribute = matches!(&token, TokenTree::Punct(punct) if punct.as_char() == '#')
      && matches!(tokens.peek(), Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Bracket);
    if is_attribute {
      tokens.next();
      continue;
    }
    return token.span().start().into();
  }
  start(node)
}

/// The outer attributes of an item. `Item::Verbatim` has none.
pub fn item_attrs(item: &Item) -> &[Attribute] {
  match item {
    | Item::Const(item) => &item.attrs,
    | Item::Enum(item) => &item.attrs,
    | Item::ExternCrate(item) => &item.attrs,
    | Item::Fn(item) => &item.attrs,
    | Item::ForeignMod(item) => &item.attrs,
    | Item::Impl(item) => &item.attrs,
    | Item::Macro(item) => &item.attrs,
    | Item::Mod(item) => &item.attrs,
    | Item::Static(item) => &item.attrs,
    | Item::Struct(item) => &item.attrs,
    | Item::Trait(item) => &item.attrs,
    | Item::TraitAlias(item) => &item.attrs,
    | Item::Type(item) => &item.attrs,
    | Item::Union(item) => &item.attrs,
    | Item::Use(item) => &item.attrs,
    | _ => &[],
  }
}

/// The comma-separated arguments of `list`, such as the predicates in
/// `cfg(all(a, b))`. Empty when they are not all meta items.
pub fn meta_arguments(list: &MetaList) -> Vec<Meta> {
  list
    .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
    .map(|arguments| arguments.into_iter().collect())
    .unwrap_or_default()
}

/// The outer attributes of a statement.
pub fn stmt_attrs(stmt: &Stmt) -> &[Attribute] {
  match stmt {
    | Stmt::Local(local) => &local.attrs,
    | Stmt::Item(item) => item_attrs(item),
    | Stmt::Expr(expr, _) => expr_attrs(expr),
    | Stmt::Macro(mac) => &mac.attrs,
  }
}

/// The outer attributes of an expression. `Expr::Verbatim` has none.
pub fn expr_attrs(expr: &Expr) -> &[Attribute] {
  match expr {
    | Expr::Array(e) => &e.attrs,
    | Expr::Assign(e) => &e.attrs,
    | Expr::Async(e) => &e.attrs,
    | Expr::Await(e) => &e.attrs,
    | Expr::Binary(e) => &e.attrs,
    | Expr::Block(e) => &e.attrs,
    | Expr::Break(e) => &e.attrs,
    | Expr::Call(e) => &e.attrs,
    | Expr::Cast(e) => &e.attrs,
    | Expr::Closure(e) => &e.attrs,
    | Expr::Const(e) => &e.attrs,
    | Expr::Continue(e) => &e.attrs,
    | Expr::Field(e) => &e.attrs,
    | Expr::ForLoop(e) => &e.attrs,
    | Expr::Group(e) => &e.attrs,
    | Expr::If(e) => &e.attrs,
    | Expr::Index(e) => &e.attrs,
    | Expr::Infer(e) => &e.attrs,
    | Expr::Let(e) => &e.attrs,
    | Expr::Lit(e) => &e.attrs,
    | Expr::Loop(e) => &e.attrs,
    | Expr::Macro(e) => &e.attrs,
    | Expr::Match(e) => &e.attrs,
    | Expr::MethodCall(e) => &e.attrs,
    | Expr::Paren(e) => &e.attrs,
    | Expr::Path(e) => &e.attrs,
    | Expr::Range(e) => &e.attrs,
    | Expr::RawAddr(e) => &e.attrs,
    | Expr::Reference(e) => &e.attrs,
    | Expr::Repeat(e) => &e.attrs,
    | Expr::Return(e) => &e.attrs,
    | Expr::Struct(e) => &e.attrs,
    | Expr::Try(e) => &e.attrs,
    | Expr::TryBlock(e) => &e.attrs,
    | Expr::Tuple(e) => &e.attrs,
    | Expr::Unary(e) => &e.attrs,
    | Expr::Unsafe(e) => &e.attrs,
    | Expr::While(e) => &e.attrs,
    | Expr::Yield(e) => &e.attrs,
    | _ => &[],
  }
}

/// Only the literal `#[cfg(test)]`. `tests-location` already rejects every other test-only item in a production file.
pub(crate) fn is_literal_cfg_test(attr: &Attribute) -> bool {
  attr.path().is_ident("cfg") && attr.parse_args::<Ident>().is_ok_and(|option| option == "test")
}
