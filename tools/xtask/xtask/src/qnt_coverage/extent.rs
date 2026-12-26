// SPDX-License-Identifier: Apache-2.0
//! Where the body of an action ends when a `val` or `def` follows it.

use crate::qnt_imports::Token;

/// The number of tokens in `(parameters): type = body`, the tokens after the name of an action.
///
/// An action may bind names without a block, `action a = val x = 1 any { .. }`, so the depth of the
/// brackets does not tell such a `val` from one of the module. The body ends at the first `val` or
/// `def` that follows a complete expression.
pub(super) fn action_extent(tokens: &[Token]) -> usize {
  let mut scan = Scan { tokens, at: 0, expects: true, owed: 0, subjects: 0 };
  scan.skip_header();
  while let Some(token) = tokens.get(scan.at) {
    match token {
      | Token::Ident(name) if is_binding(name) => {
        if scan.is_complete() {
          break;
        }
        scan.start_expression();
        scan.owed += 1;
        scan.skip_header();
      },
      | Token::Ident(name) => scan.word(name),
      | Token::Symbol(symbol) => scan.symbol(symbol),
      | Token::Number(_) | Token::StringLit(_) => scan.operand(),
    }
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

impl Scan<'_> {
  fn is_complete(&self) -> bool {
    !self.expects && self.owed == 0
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
      | "and" | "or" | "iff" | "implies" | "else" => {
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
      // `x'` is an operand like `x`.
      | "'" => self.at += 1,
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

fn is_binding(name: &str) -> bool {
  matches!(name, "pure" | "val" | "def" | "nondet")
}
