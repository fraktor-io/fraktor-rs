// SPDX-License-Identifier: Apache-2.0
//! Where an expression ends that no bracket or comma closes: the body of an action before a `val`
//! or `def`, and the value of a local binding before the expression that uses it.

use crate::qnt_imports::Token;

/// The number of tokens in `(parameters): type = body`, the tokens after the name of an action.
///
/// An action may bind names without a block, `action a = val x = 1 any { .. }`, so the depth of the
/// brackets does not tell such a `val` from one of the module. The body ends at the first `val` or
/// `def` that follows a complete expression.
pub(super) fn action_extent(tokens: &[Token]) -> usize {
  let mut scan = Scan::new(tokens);
  scan.skip_header();
  while let Some(token) = tokens.get(scan.at) {
    if scan.is_complete() && matches!(token, Token::Ident(name) if is_binding(name)) {
      break;
    }
    scan.step(token);
  }
  scan.at.min(tokens.len())
}

/// The number of tokens in the value of a local binding, the tokens after its `=`.
///
/// In `val x = 1 any { .. }` the value ends where the next expression starts beside it. A body that
/// starts with a bracket, `val x = y [x]`, reads as an index and counts as a part of the value.
pub(super) fn value_extent(tokens: &[Token]) -> usize {
  let mut scan = Scan::new(tokens);
  while let Some(token) = tokens.get(scan.at) {
    if ends_item(token) || scan.is_complete() && scan.starts_expression(token) {
      break;
    }
    scan.step(token);
  }
  scan.at.min(tokens.len())
}

struct Scan<'a> {
  tokens:   &'a [Token],
  at:       usize,
  /// Whether an operand has to come next.
  expects:  bool,
  /// The local bindings whose value is read or being read, but whose body has not started.
  owed:     usize,
  /// The `match` expressions whose arms have not started.
  subjects: usize,
}

impl<'a> Scan<'a> {
  fn new(tokens: &'a [Token]) -> Self {
    Self { tokens, at: 0, expects: true, owed: 0, subjects: 0 }
  }

  fn is_complete(&self) -> bool {
    !self.expects && self.owed == 0
  }

  /// Whether `token` cannot continue the complete expression before it.
  fn starts_expression(&self, token: &Token) -> bool {
    match token {
      | Token::Ident(name) => !is_infix(name),
      | Token::Symbol(symbol) => symbol == "{" && self.subjects == 0,
      | Token::Number(_) | Token::StringLit(_) => true,
    }
  }

  fn step(&mut self, token: &Token) {
    match token {
      | Token::Ident(name) if is_binding(name) => {
        self.start_expression();
        self.owed += 1;
        self.skip_header();
      },
      | Token::Ident(name) => self.word(name),
      | Token::Symbol(symbol) => self.symbol(symbol),
      | Token::Number(_) | Token::StringLit(_) => self.operand(),
    }
  }

  /// Two expressions stand side by side only when the second one is the body of a binding.
  fn start_expression(&mut self) {
    if !self.expects {
      self.owed = self.owed.saturating_sub(1);
    }
    self.expects = true;
  }

  fn operand(&mut self) {
    self.start_expression();
    self.expects = false;
    self.at += 1;
  }

  fn word(&mut self, name: &str) {
    match name {
      | _ if is_infix(name) => {
        self.expects = true;
        self.at += 1;
      },
      // The block of `any` belongs to it, so an operand is still to come.
      | "all" | "any" => {
        self.start_expression();
        self.at += 1;
      },
      | "if" => {
        self.start_expression();
        self.at += 1;
        self.skip_group();
      },
      | "match" => {
        self.start_expression();
        self.subjects += 1;
        self.at += 1;
      },
      | _ => self.operand(),
    }
  }

  fn symbol(&mut self, symbol: &str) {
    match symbol {
      | "{" if !self.expects && self.subjects > 0 => {
        self.subjects -= 1;
        self.skip_group();
      },
      | "{" => {
        self.start_expression();
        self.skip_group();
        self.expects = false;
      },
      // After an operand these are its arguments or its index.
      | "(" | "[" => {
        self.skip_group();
        self.expects = false;
      },
      // `x'` is an operand like `x`, and `val x = 1;` binds like `val x = 1`.
      | "'" | ";" => self.at += 1,
      | _ => {
        self.expects = true;
        self.at += 1;
      },
    }
  }

  /// Skips `name(parameters): type =`.
  fn skip_header(&mut self) {
    let rest = &self.tokens[self.at..];
    let equals = rest.iter().position(|token| matches!(token, Token::Symbol(symbol) if symbol == "="));
    self.at += equals.map_or(rest.len(), |found| found + 1);
    self.expects = true;
  }

  /// Skips the bracket at the cursor with everything up to the one that closes it.
  fn skip_group(&mut self) {
    let mut depth = 0usize;
    while let Some(token) = self.tokens.get(self.at) {
      if let Token::Symbol(symbol) = token {
        depth += usize::from(matches!(symbol.as_str(), "{" | "(" | "["));
        depth = depth.saturating_sub(usize::from(matches!(symbol.as_str(), "}" | ")" | "]")));
      }
      self.at += 1;
      if depth == 0 {
        break;
      }
    }
  }
}

/// Whether the token ends the bracket or the item around the expression.
fn ends_item(token: &Token) -> bool {
  matches!(token, Token::Symbol(symbol) if matches!(symbol.as_str(), "}" | ")" | "]" | "," | "|"))
}

/// Whether the word joins the expression before it with the one after it.
fn is_infix(name: &str) -> bool {
  matches!(name, "and" | "or" | "iff" | "implies" | "else")
}

pub(super) fn is_binding(name: &str) -> bool {
  matches!(name, "pure" | "val" | "def" | "nondet")
}
