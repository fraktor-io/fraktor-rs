// SPDX-License-Identifier: Apache-2.0
//! The names in the body of an action, with the branches of a conditional and the alternatives of
//! `any { .. }` kept apart.

use crate::qnt_imports::Token;

/// A part of an action, in the order in which Quint evaluates it.
#[derive(Debug)]
pub(super) enum Part {
  /// A name, `[r, push]` for `r::push`.
  Name(Vec<String>),
  /// The branches of an `if` or the arms of a `match`, of which one runs.
  Branches(Vec<Vec<Part>>),
  /// The alternatives of `any { .. }`, of which one runs.
  Any(Vec<Vec<Part>>),
}

impl Part {
  /// Whether an `any { .. }` is written here, and not only in an action that is named here.
  pub(super) fn has_any(&self) -> bool {
    match self {
      | Self::Name(_) => false,
      | Self::Branches(branches) => branches.iter().flatten().any(Self::has_any),
      | Self::Any(_) => true,
    }
  }
}

/// Reads `(parameters): type = body`, the tokens after the name of an action.
pub(super) fn action_body(tokens: &[Token]) -> Vec<Part> {
  let mut reader = Reader { tokens, at: 0 };
  while reader.at < tokens.len() && !reader.eat("=") {
    reader.at += 1;
  }
  reader.expression()
}

struct Reader<'a> {
  tokens: &'a [Token],
  at:     usize,
}

impl Reader<'_> {
  fn symbol(&self) -> Option<&str> {
    match self.tokens.get(self.at) {
      | Some(Token::Symbol(symbol)) => Some(symbol),
      | _ => None,
    }
  }

  fn eat(&mut self, expected: &str) -> bool {
    let found = match self.tokens.get(self.at) {
      | Some(Token::Symbol(text) | Token::Ident(text)) => text == expected,
      | _ => false,
    };
    self.at += usize::from(found);
    found
  }

  /// The expressions up to the bracket that closes them, which is read too.
  fn items(&mut self) -> Vec<Vec<Part>> {
    let mut items = Vec::new();
    while self.at < self.tokens.len() {
      items.push(self.expression());
      let closed = self.symbol().is_some_and(closes);
      self.at += 1;
      if closed {
        break;
      }
    }
    items
  }

  /// The parts up to a token that ends an expression. That token stays unread.
  fn expression(&mut self) -> Vec<Part> {
    let mut parts = Vec::new();
    while let Some(token) = self.tokens.get(self.at) {
      match token {
        | Token::Symbol(symbol) if closes(symbol) || symbol == "," || symbol == "|" => break,
        | Token::Ident(name) if name == "else" => break,
        | Token::Symbol(symbol) if opens(symbol) => {
          self.at += 1;
          parts.extend(self.items().into_iter().flatten());
        },
        | Token::Ident(name) if name == "if" => {
          self.at += 1;
          parts.push(self.conditional());
        },
        | Token::Ident(name) if name == "match" => {
          self.at += 1;
          parts.push(self.arms());
        },
        | Token::Ident(name) => {
          let after_dot = self.follows_dot();
          self.at += 1;
          if name == "any" && self.eat("{") {
            parts.push(self.any());
          } else {
            let path = self.path(name.clone());
            if !self.ends_field(after_dot) {
              parts.push(path);
            }
          }
        },
        | _ => self.at += 1,
      }
    }
    parts
  }

  fn follows_dot(&self) -> bool {
    let before = self.at.checked_sub(1).and_then(|at| self.tokens.get(at));
    matches!(before, Some(Token::Symbol(symbol)) if symbol == ".")
  }

  /// Whether the name before the cursor is a field: the label in `{ fire: true }` or the member in
  /// `s.fire`. `x.fire()` is no member, because Quint reads it as `fire(x)`.
  fn ends_field(&self, after_dot: bool) -> bool {
    match self.symbol() {
      | Some(":") => true,
      | Some("(") => false,
      | _ => after_dot,
    }
  }

  /// `(condition) then else other`. The condition is a value and names no action.
  fn conditional(&mut self) -> Part {
    if self.eat("(") {
      self.items();
    }
    let then = self.expression();
    let other = if self.eat("else") { self.expression() } else { Vec::new() };
    Part::Branches(vec![then, other])
  }

  /// `{ first, second }`. A comma after the last alternative starts no other one.
  fn any(&mut self) -> Part {
    let mut alternatives = self.items();
    alternatives.retain(|parts| !parts.is_empty());
    Part::Any(alternatives)
  }

  /// `value { | pattern => expression | .. }`. The value names no action either.
  fn arms(&mut self) -> Part {
    while self.at < self.tokens.len() && !self.eat("{") {
      if self.eat("(") || self.eat("[") {
        self.items();
      } else {
        self.at += 1;
      }
    }
    // The first `|` is optional.
    self.eat("|");
    Part::Branches(self.items())
  }

  fn path(&mut self, first: String) -> Part {
    let mut path = vec![first];
    while self.eat("::") {
      if let Some(Token::Ident(name)) = self.tokens.get(self.at) {
        path.push(name.clone());
        self.at += 1;
      }
    }
    Part::Name(path)
  }
}

fn opens(symbol: &str) -> bool {
  matches!(symbol, "{" | "(" | "[")
}

fn closes(symbol: &str) -> bool {
  matches!(symbol, "}" | ")" | "]")
}
