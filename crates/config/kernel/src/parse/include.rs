// SPDX-License-Identifier: Apache-2.0

//! `include` statements per "Include syntax" in `HOCON.md`. Nothing here opens what a statement names.

use alloc::{format, string::String};

use fraktor_config_domain::include::{UrlRule, UrlVerdict};

use crate::{
  config_error::ConfigError,
  include::IncludeContext,
  parse::tokenizer::{TokenKind, Tokenizer},
};

/// What the parser does with an `include` statement.
pub(crate) enum IncludeHandling<'c, 'r> {
  /// Fails, since there is no includer that could follow the statement.
  Refuse,
  /// Takes an empty object for whatever the statement names, a required resource as well.
  Ignore,
  /// Reads what the statement names in its place.
  Follow(&'c mut IncludeContext<'r>),
}

/// The word around the name of a resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IncludeResource {
  Heuristic,
  File,
  Classpath,
  Url,
}

/// An `include` statement as it is written.
pub(crate) struct IncludeStatement {
  pub(crate) line: usize,
  pub(crate) resource: IncludeResource,
  pub(crate) name: String,
  pub(crate) required: bool,
}

impl IncludeStatement {
  /// Reads the statement whose `include` keyword comes next.
  pub(crate) fn read(tokenizer: &mut Tokenizer<'_>) -> Result<Self, ConfigError> {
    let line = tokenizer.line();
    tokenizer.take("include")?;
    tokenizer.peek_byte_after_ws()?;
    let required = tokenizer.take("required(")?;
    if required {
      tokenizer.peek_byte_after_ws()?;
    }
    let (resource, name) = read_resource(tokenizer)?;
    if required {
      close_parenthesis(tokenizer)?;
    }
    Ok(Self { line, resource, name, required })
  }
}

fn read_resource(tokenizer: &mut Tokenizer<'_>) -> Result<(IncludeResource, String), ConfigError> {
  for (kind, resource) in
    [("file(", IncludeResource::File), ("classpath(", IncludeResource::Classpath), ("url(", IncludeResource::Url)]
  {
    if !tokenizer.take(kind)? {
      continue;
    }
    let line = tokenizer.line();
    let TokenKind::String(name) = next_kind(tokenizer)? else {
      return Err(tokenizer.err(line, &format!("expected a quoted string in {kind})")));
    };
    if resource == IncludeResource::Url && UrlRule::judge(name.as_bytes()) == UrlVerdict::Refused {
      return Err(tokenizer.err(line, "include url() names an invalid URL"));
    }
    close_parenthesis(tokenizer)?;
    return Ok((resource, name));
  }
  let line = tokenizer.line();
  match next_kind(tokenizer)? {
    | TokenKind::String(name) => Ok((IncludeResource::Heuristic, name)),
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
