// SPDX-License-Identifier: Apache-2.0

//! `include` statements per "Include syntax" in `HOCON.md`. Nothing here opens what a statement names.

use alloc::format;
use core::net::Ipv6Addr;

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

/// Whether `text` is a URL to config 1.4.9, which makes a `java.net.URL` before it asks the includer:
/// one with a protocol that the JDK handles, and with a well-formed host and port.
fn is_url(text: &str) -> bool {
  let mut url = text.trim_matches(|character| character <= ' ');
  loop {
    if let Some((_, rest)) = url.split_once(':').filter(|(prefix, _)| prefix.eq_ignore_ascii_case("url")) {
      url = rest;
    }
    let Some((protocol, rest)) = url.split_once(':') else {
      return false;
    };
    let is = |name: &&str| protocol.eq_ignore_ascii_case(name);
    if is(&"jar") {
      let Some((archive, _)) = rest.rsplit_once("!/") else {
        return false;
      };
      url = archive;
      continue;
    }
    if is(&"mailto") {
      return !rest.is_empty();
    }
    return ["http", "https", "ftp", "file", "jrt", "jmod"].iter().any(is) && has_valid_authority(rest);
  }
}

fn has_valid_authority(rest: &str) -> bool {
  let Some(rest) = rest.strip_prefix("//") else {
    return true;
  };
  let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
  let host_and_port = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
  let port = if let Some(bracketed) = host_and_port.strip_prefix('[') {
    let Some((address, port)) = bracketed.split_once(']') else {
      return false;
    };
    let address = address.split_once('%').map_or(address, |(address, _)| address);
    if address.parse::<Ipv6Addr>().is_err() {
      return false;
    }
    if port.is_empty() {
      return true;
    }
    port.strip_prefix(':')
  } else {
    host_and_port.split_once(':').map(|(_, port)| port).or(Some(""))
  };
  port.is_some_and(|port| port.is_empty() || port.parse::<i32>().is_ok_and(|port| port >= -1))
}
