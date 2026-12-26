// SPDX-License-Identifier: Apache-2.0

//! `include` statements per "Include syntax" in `HOCON.md`. Nothing here opens what a statement names.

use alloc::format;
use core::net::Ipv6Addr;

use fraktor_config_domain::include::{UrlRule, UrlVerdict};

use crate::{
  config_error::ConfigError,
  parse::tokenizer::{TokenKind, Tokenizer},
};

/// What the parser does with an `include` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IncludeHandling {
  /// Fails, since there is no includer that could follow the statement.
  Refuse,
  /// Takes an empty object for whatever the statement names, a required resource as well.
  Ignore,
}

impl IncludeHandling {
  /// Reads the statement whose `include` keyword comes next.
  pub(crate) fn read_statement(self, tokenizer: &mut Tokenizer<'_>) -> Result<(), ConfigError> {
    let line = tokenizer.line();
    tokenizer.take("include")?;
    tokenizer.peek_byte_after_ws()?;
    if tokenizer.take("required(")? {
      tokenizer.peek_byte_after_ws()?;
      read_resource(tokenizer)?;
      close_parenthesis(tokenizer)?;
    } else {
      read_resource(tokenizer)?;
    }
    match self {
      | Self::Ignore => Ok(()),
      | Self::Refuse => Err(tokenizer.err(line, "an include statement cannot be followed without an includer")),
    }
  }
}

fn read_resource(tokenizer: &mut Tokenizer<'_>) -> Result<(), ConfigError> {
  for kind in ["file(", "classpath(", "url("] {
    if !tokenizer.take(kind)? {
      continue;
    }
    let line = tokenizer.line();
    let TokenKind::String(name) = next_kind(tokenizer)? else {
      return Err(tokenizer.err(line, &format!("expected a quoted string in {kind})")));
    };
    if kind == "url(" && !is_url(&name) {
      return Err(tokenizer.err(line, "include url() names an invalid URL"));
    }
    return close_parenthesis(tokenizer);
  }
  let line = tokenizer.line();
  match next_kind(tokenizer)? {
    | TokenKind::String(_) => Ok(()),
    | _ => Err(tokenizer.err(
      line,
      "expected a quoted resource name, file(), classpath(), url(), or required() after include, without a space before '('",
    )),
  }
}

/// The next token, or [`TokenKind::Eof`] when what follows cannot be a quoted string.
fn next_kind(tokenizer: &mut Tokenizer<'_>) -> Result<TokenKind, ConfigError> {
  match tokenizer.peek_byte_after_ws()? {
    | Some((b'"', _)) => tokenizer.next_token().map(|token| token.kind),
    | _ => Ok(TokenKind::Eof),
  }
}

fn close_parenthesis(tokenizer: &mut Tokenizer<'_>) -> Result<(), ConfigError> {
  tokenizer.peek_byte_after_ws()?;
  if tokenizer.take(")")? {
    Ok(())
  } else {
    Err(tokenizer.err(tokenizer.line(), "expected ')' after the resource name of an include"))
  }
}

/// Whether [`UrlRule`] takes `text`, and the address in its brackets, if any, is one to [`Ipv6Addr`].
fn is_url(text: &str) -> bool {
  match UrlRule::judge(text.as_bytes()) {
    | UrlVerdict::Refused => false,
    | UrlVerdict::Accepted => true,
    | UrlVerdict::AcceptedIfIpv6 { start, end } => {
      text.get(start..end).is_some_and(|address| address.parse::<Ipv6Addr>().is_ok())
    },
  }
}
