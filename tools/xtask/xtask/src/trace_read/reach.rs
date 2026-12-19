// SPDX-License-Identifier: Apache-2.0
//! Read what the syntax alone says about whether code runs: `cfg` predicates, literal
//! conditions and statements after a diverging one (#1329).
use syn::{punctuated::Punctuated, Attribute, Block, Expr, ExprLit, Item, Lit, Macro, Meta, Stmt, Token};
use trace_read_domain::{
  block_halts, branch_runs, builtin_macro, cfg_all, cfg_any, cfg_not, statement_runs, Condition,
};

use super::Macros;

const DIVERGING_MACROS: [&str; 4] = ["panic", "unreachable", "todo", "unimplemented"];

fn predicate(meta: &Meta) -> Condition {
  let Meta::List(list) = meta else { return Condition::Unknown };
  let Ok(args) = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) else {
    return Condition::Unknown;
  };
  if list.path.is_ident("all") {
    args.iter().fold(Condition::Always, |acc, arg| cfg_all(acc, predicate(arg)))
  } else if list.path.is_ident("any") {
    args.iter().fold(Condition::Never, |acc, arg| cfg_any(acc, predicate(arg)))
  } else if list.path.is_ident("not") && args.len() == 1 {
    cfg_not(predicate(&args[0]))
  } else {
    Condition::Unknown
  }
}

/// `cfg!(..)` and `#[cfg(..)]` take the same predicate; wrap it to reuse `all`.
fn cfg_tokens(tokens: &proc_macro2::TokenStream) -> Condition {
  syn::parse2::<Meta>(quote::quote!(all(#tokens))).map_or(Condition::Unknown, |meta| predicate(&meta))
}

fn names_cfg(tokens: proc_macro2::TokenStream) -> bool {
  tokens.into_iter().any(|token| match token {
    | proc_macro2::TokenTree::Ident(id) => id == "cfg",
    | proc_macro2::TokenTree::Group(group) => names_cfg(group.stream()),
    | _ => false,
  })
}

/// `cfg_attr` that can expand to a `cfg` makes the statement's compilation unknown.
pub(super) fn cfg(attrs: &[Attribute]) -> Condition {
  attrs.iter().fold(Condition::Always, |acc, attr| {
    let value = match &attr.meta {
      | Meta::List(list) if attr.path().is_ident("cfg") => cfg_tokens(&list.tokens),
      | Meta::List(list) if attr.path().is_ident("cfg_attr") && names_cfg(list.tokens.clone()) => Condition::Unknown,
      | _ if attr.path().is_ident("cfg") => Condition::Unknown,
      | _ => Condition::Always,
    };
    cfg_all(acc, value)
  })
}

pub(super) fn compiled(attrs: &[Attribute]) -> bool {
  statement_runs(cfg(attrs), false)
}

pub(super) fn item_attrs(item: &Item) -> &[Attribute] {
  match item {
    | Item::Fn(f) => &f.attrs,
    | Item::Const(c) => &c.attrs,
    | Item::Static(s) => &s.attrs,
    | Item::Mod(m) => &m.attrs,
    | Item::Use(u) => &u.attrs,
    | Item::Macro(m) => &m.attrs,
    | _ => &[],
  }
}

pub(super) fn expr_attrs(expr: &Expr) -> &[Attribute] {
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

/// The `cfg` that decides whether the statement is compiled at all.
pub(super) fn statement_cfg(stmt: &Stmt) -> Condition {
  match stmt {
    | Stmt::Local(local) => cfg(&local.attrs),
    | Stmt::Item(item) => cfg(item_attrs(item)),
    | Stmt::Expr(expr, _) => cfg(expr_attrs(expr)),
    | Stmt::Macro(mac) => cfg(&mac.attrs),
  }
}

fn diverging_macro(mac: &Macro, macros: &Macros) -> bool {
  mac.path.segments.last().is_some_and(|segment| DIVERGING_MACROS.iter().any(|name| segment.ident == *name))
    && builtin_macro(macros.binding(&mac.path))
}

/// A statement that never completes, so its block's later statements never run.
pub(super) fn diverges(stmt: &Stmt, macros: &Macros) -> bool {
  match stmt {
    | Stmt::Expr(Expr::Return(_) | Expr::Break(_) | Expr::Continue(_), _) => true,
    | Stmt::Expr(Expr::Macro(mac), _) => diverging_macro(&mac.mac, macros),
    | Stmt::Macro(mac) => diverging_macro(&mac.mac, macros),
    | _ => false,
  }
}

fn block_exits(block: &Block, macros: &Macros) -> bool {
  block.stmts.iter().any(|stmt| block_halts(statement_cfg(stmt), diverges(stmt, macros) || branches_exit(stmt, macros)))
}

fn expression_exits(expr: &Expr, macros: &Macros) -> bool {
  match expr {
    | Expr::Block(block) if block.label.is_none() => block_exits(&block.block, macros),
    | Expr::Paren(paren) => expression_exits(&paren.expr, macros),
    | Expr::Return(_) => true,
    // A match exits when every arm it can compile exits.
    | Expr::Match(m) => {
      let mut arms = m.arms.iter().filter(|arm| cfg(&arm.attrs) != Condition::Never).peekable();
      arms.peek().is_some() && arms.all(|arm| expression_exits(&arm.body, macros))
    },
    | Expr::If(branch) => {
      let known = condition(&branch.cond, macros);
      (!branch_runs(known, true) || block_exits(&branch.then_branch, macros))
        && (!branch_runs(known, false) || branch.else_branch.as_ref().is_some_and(|(_, e)| expression_exits(e, macros)))
    },
    | _ => false,
  }
}

pub(super) fn branches_exit(stmt: &Stmt, macros: &Macros) -> bool {
  matches!(stmt, Stmt::Expr(expr, _) if expression_exits(expr, macros))
}

/// A literal `true` or `false`, or `cfg!(..)`, decides an `if` or `while` before it runs.
pub(super) fn condition(expr: &Expr, macros: &Macros) -> Condition {
  match expr {
    | Expr::Lit(ExprLit { lit: Lit::Bool(value), .. }) => {
      if value.value {
        Condition::Always
      } else {
        Condition::Never
      }
    },
    | Expr::Macro(mac) if mac.mac.path.is_ident("cfg") && builtin_macro(macros.binding(&mac.mac.path)) => {
      cfg_tokens(&mac.mac.tokens)
    },
    | Expr::Paren(inner) => condition(&inner.expr, macros),
    | _ => Condition::Unknown,
  }
}
