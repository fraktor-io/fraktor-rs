// SPDX-License-Identifier: Apache-2.0
//! States of a protocol are sum types. A raw `int` or `str` for one shows in the name of a field,
//! in constants with a common first word, or in a comment that lists what the numbers mean.

use std::collections::BTreeMap;

use super::{
  diagnostic::Findings,
  source::{ident, is_symbol, nesting, Form, Source},
};
use crate::qnt_imports::Token;

const RULE: &str = "state-code";
const HELP: &str = "declare a sum type, such as `type Phase = | Idle | Running`, and use it here";
/// Last words of a name that stands for one of a few states.
const DISCRIMINANTS: [&str; 7] = ["state", "status", "phase", "mode", "stage", "kind", "code"];

fn is_discriminant(word: &str) -> bool {
  let word = word.to_ascii_lowercase();
  let is_plural_of = |one: &&str| {
    word.strip_suffix("es").or(word.strip_suffix('s')) == Some(*one) || word.strip_suffix('s') == Some(*one)
  };
  DISCRIMINANTS.contains(&word.as_str()) || DISCRIMINANTS.iter().any(is_plural_of)
}

/// The last word of a camel-case name.
fn last_word(name: &str) -> &str {
  &name[name.rfind(|character: char| character.is_ascii_uppercase()).unwrap_or(0)..]
}

/// The last token of the type that starts at `tokens[at]`.
fn end_of_type(tokens: &[Token], at: usize) -> Option<&Token> {
  let mut depth = 0;
  let mut last = None;
  for token in &tokens[at..] {
    depth += nesting(token);
    if depth < 0 || (depth == 0 && is_symbol(Some(token), ",")) {
      break;
    }
    last = Some(token);
  }
  last
}

fn is_raw(token: Option<&Token>) -> bool {
  matches!(ident(token), Some("int" | "str"))
}

/// The names in `tokens` that stand for a state and have a raw type.
fn raw_fields(tokens: &[Token]) -> Vec<&str> {
  let field = |at: usize| {
    let name = ident(tokens.get(at)).filter(|name| is_discriminant(last_word(name)))?;
    (is_symbol(tokens.get(at + 1), ":") && is_raw(end_of_type(tokens, at + 2))).then_some(name)
  };
  (0..tokens.len()).filter_map(field).collect()
}

/// Whether a comment says what a number means, such as `0 = idle` or `0: idle, 1: busy`.
fn lists_codes(comment: &str) -> bool {
  let mut listed = vec![];
  let mut words = comment.split([' ', ',', ';', '(', '`', '|']).filter(|word| !word.is_empty()).peekable();
  let mut before = "";
  while let Some(word) = words.next() {
    let (number, sign) = match word.split_once(['=', ':']) {
      | Some((number, rest)) if rest.is_empty() || rest.starts_with(char::is_alphabetic) => {
        (number, &word[number.len()..=number.len()])
      },
      | _ => (word, words.peek().copied().unwrap_or_default()),
    };
    let is_term = !matches!(before, "+" | "-" | "*" | "/" | "%" | "<" | ">" | "==" | "!=");
    let names = if number.len() + 1 < word.len() {
      true
    } else {
      let next = if number == word { words.clone().nth(1) } else { words.peek().copied() };
      next.is_some_and(|next| next.starts_with(|first: char| first.is_alphabetic() || first == '"'))
    };
    if is_term && names && !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()) {
      listed.push((number.to_owned(), sign.to_owned()));
    }
    before = word;
  }
  let has = |number: &str, signs: &[&str]| listed.iter().any(|(n, s)| n == number && signs.contains(&s.as_str()));
  let pairs = [":", "=>", "->", "="];
  has("0", &["="]) || (has("0", &pairs) && has("1", &pairs))
}

/// The part of a line behind its first `//` outside a string.
fn comment_of(line: &str) -> Option<&str> {
  let outside = |at: &usize| line[..*at].matches('"').count().is_multiple_of(2);
  line.match_indices("//").map(|(at, _)| at).find(outside).map(|at| line[at..].trim_start_matches('/'))
}

pub(super) fn check(source: &Source<'_>, found: &mut Findings<'_>) {
  for (index, line) in source.lines.iter().enumerate() {
    if comment_of(line).is_some_and(lists_codes) {
      found.add(index + 1, RULE, "a comment gives numbers the meaning of states", HELP);
    }
  }
  for module in &source.modules {
    let mut constants: BTreeMap<&str, Vec<(usize, &str)>> = BTreeMap::new();
    for declaration in &module.declarations {
      let raw = matches!(declaration.form, Form::Type | Form::Var).then(|| raw_fields(&declaration.tokens));
      for name in raw.unwrap_or_default() {
        found.add(declaration.line, RULE, format!("`{name}` is a state with a raw type"), HELP);
      }
      let is_alias = is_symbol(declaration.tokens.first(), "=") && is_raw(declaration.tokens.get(1));
      let is_state = is_discriminant(last_word(&declaration.name));
      if declaration.form == Form::Type && declaration.tokens.len() == 2 && is_alias && is_state {
        found.add(declaration.line, RULE, format!("type `{}` is a state with a raw type", declaration.name), HELP);
      }
      let first = declaration.name.split('_').next().unwrap_or_default();
      let is_number = matches!(declaration.tokens.last(), Some(Token::Number(_)));
      if declaration.form == Form::PureVal && is_number && is_discriminant(first) {
        constants.entry(first).or_default().push((declaration.line, &declaration.name));
      }
    }
    for (line, name) in constants.into_values().filter(|names| names.len() > 1).flatten() {
      found.add(line, RULE, format!("constant `{name}` numbers a state"), HELP);
    }
  }
}
