// SPDX-License-Identifier: Apache-2.0
//! The names in the body of an action, with the branches of a conditional and the alternatives of
//! `any { .. }` kept apart. A name that the action binds itself is left out where it is bound.

use super::extent::{is_binding, value_extent};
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
  let mut reader = Reader { tokens, at: 0, bound: Vec::new() };
  reader.parameters();
  reader.expression()
}

struct Reader<'a> {
  tokens: &'a [Token],
  at:     usize,
  /// The local names that hold at the cursor. Each one hides an action with the same name.
  bound:  Vec<String>,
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

  /// The parts up to a token that ends an expression. That token stays unread. What the
  /// expression binds ends with it.
  fn expression(&mut self) -> Vec<Part> {
    let outer = self.bound.len();
    let parts = self.parts();
    self.bound.truncate(outer);
    parts
  }

  fn parts(&mut self) -> Vec<Part> {
    let mut parts = Vec::new();
    while let Some(token) = self.tokens.get(self.at) {
      match token {
        | Token::Symbol(symbol) if closes(symbol) || symbol == "," || symbol == "|" => break,
        | Token::Ident(name) if name == "else" => break,
        | Token::Symbol(symbol) if opens(symbol) => {
          self.lambda_parameters();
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
        | Token::Ident(name) if is_binding(name) => {
          self.at += 1;
          parts.extend(self.binding());
        },
        | Token::Ident(name) => {
          let after_dot = self.follows_dot();
          self.at += 1;
          if name == "any" && self.eat("{") {
            parts.push(self.any());
          } else if self.symbol() == Some("=>") {
            self.bound.push(name.clone());
          } else {
            let path = self.path(name.clone());
            if !self.ends_field(after_dot) && !self.is_local(&path) {
              parts.push(Part::Name(path));
            }
          }
        },
        | _ => self.at += 1,
      }
    }
    parts
  }

  /// Reads `name(parameters): type = value` after `val`, `def`, `nondet` or the `pure` before them.
  /// The name holds up to the end of the expression around the binding, the parameters only in the
  /// value.
  fn binding(&mut self) -> Vec<Part> {
    if !self.eat("val") {
      self.eat("def");
    }
    if let Some(Token::Ident(name)) = self.tokens.get(self.at) {
      self.bound.push(name.clone());
      self.at += 1;
    } else {
      // `val (x, y) = pair`
      let end = self.group_end();
      self.bind_all(end);
      self.at = end;
    }
    let outer = self.bound.len();
    self.parameters();
    let tokens = self.tokens;
    self.tokens = &tokens[..self.at + value_extent(&tokens[self.at..])];
    let value = self.expression();
    self.at = self.tokens.len();
    self.tokens = tokens;
    self.bound.truncate(outer);
    value
  }

  /// Binds the names in `(x: type, y): type =` and reads up to the value after it.
  fn parameters(&mut self) {
    let mut depth = 0usize;
    let mut names = self.symbol() == Some("(");
    while self.at < self.tokens.len() && !self.eat("=") {
      match &self.tokens[self.at] {
        | Token::Symbol(symbol) if opens(symbol) => depth += 1,
        | Token::Symbol(symbol) if closes(symbol) => {
          depth = depth.saturating_sub(1);
          names &= depth > 0;
        },
        | Token::Ident(name) if names && depth == 1 && self.starts_item() => self.bound.push(name.clone()),
        | _ => {},
      }
      self.at += 1;
    }
  }

  /// Whether the token at the cursor is the first one after a `(` or a comma.
  fn starts_item(&self) -> bool {
    let before = self.at.checked_sub(1).and_then(|at| self.tokens.get(at));
    matches!(before, Some(Token::Symbol(symbol)) if symbol == "(" || symbol == ",")
  }

  /// Binds the names in the bracket at the cursor when it is the left side of `(x, y) => ..`, also
  /// in a pattern `Held(x) => ..`. They hold up to the end of the expression around them.
  fn lambda_parameters(&mut self) {
    let end = self.group_end();
    if matches!(self.tokens.get(end), Some(Token::Symbol(symbol)) if symbol == "=>") {
      self.bind_all(end);
    }
  }

  fn bind_all(&mut self, end: usize) {
    let names = self.tokens[self.at..end].iter().filter_map(|token| match token {
      | Token::Ident(name) => Some(name.clone()),
      | _ => None,
    });
    self.bound.extend(names);
  }

  /// The place after the bracket that closes the one at the cursor.
  fn group_end(&self) -> usize {
    let mut depth = 0usize;
    for (at, token) in self.tokens.iter().enumerate().skip(self.at) {
      if let Token::Symbol(symbol) = token {
        depth += usize::from(opens(symbol));
        depth = depth.saturating_sub(usize::from(closes(symbol)));
      }
      if depth == 0 {
        return at + 1;
      }
    }
    self.tokens.len()
  }

  /// `r::push` is never local, because a qualifier names an instance.
  fn is_local(&self, path: &[String]) -> bool {
    matches!(path, [name] if self.bound.contains(name))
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

  fn path(&mut self, first: String) -> Vec<String> {
    let mut path = vec![first];
    while self.eat("::") {
      if let Some(Token::Ident(name)) = self.tokens.get(self.at) {
        path.push(name.clone());
        self.at += 1;
      }
    }
    path
  }
}

fn opens(symbol: &str) -> bool {
  matches!(symbol, "{" | "(" | "[")
}

fn closes(symbol: &str) -> bool {
  matches!(symbol, "}" | ")" | "]")
}
