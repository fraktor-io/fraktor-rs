// SPDX-License-Identifier: Apache-2.0
//! The modules and top-level declarations of a `.qnt` file with their lines and the comments above
//! them. It reads brackets and keywords and resolves no name. A `val` or `def` that an expression
//! nests without braces counts as a declaration, so it cannot hide one.

use crate::{
  qnt_imports::{lex_quint_with_offsets, Token},
  spec_kind::text::without_comments,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Form {
  Import,
  PureVal,
  PureDef,
  Type,
  Var,
  Val,
  Action,
  Run,
  /// `const`, a `def` that reads the state, `assume`, `temporal`, or the declaration `invariant`.
  Other,
}

pub(super) struct Declaration {
  pub(super) form:   Form,
  /// The keywords as written, such as `pure val`.
  pub(super) word:   String,
  pub(super) name:   String,
  pub(super) line:   usize,
  /// Whether another token stands before it on its line.
  pub(super) shares: bool,
  /// Everything after the name.
  pub(super) tokens: Vec<Token>,
  /// The text without comments, from its keyword on.
  pub(super) code:   String,
}

pub(super) struct Module {
  pub(super) name:         String,
  pub(super) line:         usize,
  pub(super) declarations: Vec<Declaration>,
}

pub(super) struct Source<'a> {
  pub(super) lines:   Vec<&'a str>,
  pub(super) modules: Vec<Module>,
}

pub(super) fn is_symbol(token: Option<&Token>, symbol: &str) -> bool {
  matches!(token, Some(Token::Symbol(found)) if found == symbol)
}

pub(super) fn ident(token: Option<&Token>) -> Option<&str> {
  match token {
    | Some(Token::Ident(name)) => Some(name),
    | _ => None,
  }
}

/// The change of the bracket depth at a token.
pub(super) fn nesting(token: &Token) -> i32 {
  match token {
    | Token::Symbol(symbol) if matches!(symbol.as_str(), "(" | "[" | "{") => 1,
    | Token::Symbol(symbol) if matches!(symbol.as_str(), ")" | "]" | "}") => -1,
    | _ => 0,
  }
}

/// The form that starts at `tokens[at]`, and how many keywords it has.
fn form_at(tokens: &[(usize, Token)], at: usize) -> Option<(Form, usize)> {
  let word = |offset: usize| ident(tokens.get(at + offset).map(|(_, token)| token));
  let found = match word(0)? {
    | "pure" if word(1) == Some("val") => (Form::PureVal, 2),
    | "pure" if word(1) == Some("def") => (Form::PureDef, 2),
    | "import" | "export" => (Form::Import, 1),
    | "type" => (Form::Type, 1),
    | "var" => (Form::Var, 1),
    | "val" => (Form::Val, 1),
    | "action" => (Form::Action, 1),
    | "run" => (Form::Run, 1),
    | "pure" | "const" | "def" | "assume" | "temporal" => (Form::Other, 1),
    // `invariant` is an ordinary name everywhere but in front of another one and its `=`.
    | "invariant" if word(1).is_some() => {
      let after = tokens.get(at + 2).map(|(_, token)| token);
      return (is_symbol(after, "=") || is_symbol(after, ":")).then_some((Form::Other, 1));
    },
    | _ => return None,
  };
  Some(found)
}

impl<'a> Source<'a> {
  /// The file, or the line and the reason why it cannot be read.
  pub(super) fn parse(text: &'a str) -> Result<Self, (usize, String)> {
    let line_of = |offset: usize| text[..offset].matches('\n').count() + 1;
    let tokens = lex_quint_with_offsets(text)
      .ok_or((1, "the file has an open comment or string, or a character Quint does not know".to_owned()))?;
    let mut modules = vec![];
    let mut at = 0;
    while at < tokens.len() {
      let token = |offset: usize| tokens.get(at + offset).map(|(_, token)| token);
      let line = line_of(tokens[at].0);
      let (Some("module"), Some(name), true) = (ident(token(0)), ident(token(1)), is_symbol(token(2), "{")) else {
        return Err((line, "only `module <name> {` may stand outside the modules".into()));
      };
      let end = closing(&tokens, at + 2).ok_or((line, format!("module `{name}` has no closing brace")))?;
      let declarations = declarations(text, &tokens, at + 3, end);
      modules.push(Module { name: name.to_owned(), line, declarations });
      at = end + 1;
    }
    if modules.is_empty() {
      return Err((1, "the file has no module".into()));
    }
    Ok(Self { lines: text.lines().collect(), modules })
  }

  /// The `//` lines directly above a line, from top to bottom, with their line numbers.
  pub(super) fn comments_above(&self, line: usize) -> Vec<(usize, &'a str)> {
    let mut above: Vec<(usize, &str)> = (1..line)
      .rev()
      .map(|number| (number, self.lines[number - 1].trim()))
      .take_while(|(_, text)| text.starts_with("//"))
      .collect();
    above.reverse();
    above
  }

  /// The `//` lines between the three fixed ones and the first module.
  pub(super) fn header(&self) -> Vec<(usize, &'a str)> {
    let end = self.modules[0].line - 1;
    let lines = self.lines[..end].iter().enumerate().skip(3);
    lines.map(|(index, line)| (index + 1, line.trim())).filter(|(_, line)| line.starts_with("//")).collect()
  }
}

/// The index of the bracket that closes the one at `open`.
fn closing(tokens: &[(usize, Token)], open: usize) -> Option<usize> {
  let mut depth = 0;
  for (index, (_, token)) in tokens.iter().enumerate().skip(open) {
    depth += nesting(token);
    if depth == 0 {
      return Some(index);
    }
  }
  None
}

fn declarations(text: &str, tokens: &[(usize, Token)], start: usize, end: usize) -> Vec<Declaration> {
  let mut starts = vec![];
  let (mut depth, mut at) = (0, start);
  while at < end {
    if let Some((form, words)) = form_at(tokens, at).filter(|_| depth == 0) {
      starts.push((at, form, words));
      at += words + 1;
      continue;
    }
    depth += nesting(&tokens[at].1);
    at += 1;
  }
  let ends = starts.iter().skip(1).map(|(at, ..)| *at).chain([end]);
  let declaration = |((at, form, words), end): (&(usize, Form, usize), usize)| {
    let (offset, name_at) = (tokens[*at].0, at + words);
    let word: Vec<&str> = tokens[*at..name_at].iter().filter_map(|(_, token)| ident(Some(token))).collect();
    Declaration {
      form:   *form,
      word:   word.join(" "),
      name:   ident(tokens.get(name_at).map(|(_, token)| token)).unwrap_or_default().to_owned(),
      line:   text[..offset].matches('\n').count() + 1,
      shares: !text[tokens[at - 1].0..offset].contains('\n'),
      tokens: tokens[(name_at + 1).min(end)..end].iter().map(|(_, token)| token.clone()).collect(),
      code:   without_comments(&text[offset..tokens[end].0]),
    }
  };
  starts.iter().zip(ends).map(declaration).collect()
}
