// SPDX-License-Identifier: Apache-2.0
//! Blanks out the code that a `cfg` such as `#[cfg(any())]` removes from every build.

use alloc::{vec, vec::Vec};

use super::{
  cfg_value,
  text::{
    attribute_bracket, attributes_start, blank, find, ident_at, is_space, is_word, is_word_start, items, matching,
    matching_paren, skip_space, some_space, starts, trim, word_at, word_end, AttributeForm,
  },
  CfgOperator, CfgValue,
};

/// Words after which braces open an expression.
const EXPRESSION_WORDS: [&str; 6] = ["if", "match", "while", "in", "let", "return"];
const BLOCK_MODIFIERS: [&str; 3] = ["async", "move", "unsafe"];
const ITEM_MODIFIERS: [&str; 5] = ["async", "const", "default", "extern", "unsafe"];
const BLOCK_WORDS: [&str; 13] =
  ["fn", "mod", "impl", "struct", "enum", "trait", "union", "if", "match", "loop", "while", "for", "unsafe"];

/// `mod <name>;` or `mod <name> {`.
pub(crate) struct ModHead {
  pub(crate) start: usize,
  pub(crate) name:  (usize, usize),
  /// The place of the `;` or the `{`.
  pub(crate) open:  usize,
}

fn is_one_of(text: &[char], start: usize, end: usize, words: &[&str]) -> bool {
  words.iter().any(|word| end - start == word.len() && starts(text, start, word))
}

/// The value of a masked `cfg` predicate.
pub(crate) fn predicate_value(predicate: &[char]) -> CfgValue {
  let mut text = trim(predicate);
  if let Some((',', rest)) = text.split_last() {
    text = trim(rest);
  }
  if word_at(text, 0, "true") == Some(text.len()) {
    return CfgValue::True;
  }
  if word_at(text, 0, "false") == Some(text.len()) {
    return CfgValue::False;
  }
  let Some(open) = find(text, 0, '(') else { return CfgValue::Unknown };
  let name = trim(&text[..open]);
  let operator = [("all", CfgOperator::All), ("any", CfgOperator::Any), ("not", CfgOperator::Not)]
    .into_iter()
    .find(|(word, _)| is_one_of(name, 0, name.len(), &[word]));
  let Some((_, operator)) = operator else { return CfgValue::Unknown };
  if matching_paren(text, open) != Some(text.len() - 1) {
    return CfgValue::Unknown;
  }
  let arguments = items(&text[open + 1..text.len() - 1]).into_iter().map(trim).filter(|item| !item.is_empty());
  cfg_value(operator, &arguments.map(predicate_value).collect::<Vec<_>>())
}

/// Whether the attribute with the bracket at `bracket` is a `cfg` that is false in every build.
fn is_disabling(text: &[char], bracket: usize) -> bool {
  let name = skip_space(text, bracket + 1);
  if !starts(text, name, "cfg") {
    return false;
  }
  let open = skip_space(text, name + 3);
  starts(text, open, "(")
    && matching_paren(text, open).is_some_and(|close| predicate_value(&text[open + 1..close]) == CfgValue::False)
}

fn has_disabling_attribute(text: &[char]) -> bool {
  (0..text.len())
    .filter_map(|at| attribute_bracket(text, at, AttributeForm::Either))
    .any(|bracket| is_disabling(text, bracket))
}

/// Whether one of the inner attributes at the start of a file or of a module removes all of it.
fn is_disabled_inside(masked: &[char], start: usize) -> bool {
  let mut at = start;
  while let Some(bracket) = attribute_bracket(masked, skip_space(masked, at), AttributeForm::Inner) {
    let close = matching(masked, bracket);
    if has_disabling_attribute(&masked[skip_space(masked, at)..=close]) {
      return true;
    }
    at = close + 1;
  }
  false
}

fn skip_outer_attributes(masked: &[char], mut at: usize) -> usize {
  while let Some(bracket) = attribute_bracket(masked, skip_space(masked, at), AttributeForm::Outer) {
    at = matching(masked, bracket) + 1;
  }
  skip_space(masked, at)
}

/// The place after `pub ` or `pub(..) `.
fn visibility_end(text: &[char], at: usize) -> Option<usize> {
  let end = word_at(text, at, "pub")?;
  let open = skip_space(text, end);
  let scoped = starts(text, open, "(").then(|| find(text, open, ')')).flatten();
  scoped.and_then(|close| some_space(text, close + 1)).or_else(|| some_space(text, end))
}

fn mod_at(text: &[char], start: usize) -> Option<ModHead> {
  let keyword = visibility_end(text, start).unwrap_or(start);
  let name = some_space(text, word_at(text, keyword, "mod")?)?;
  let end = ident_at(text, name)?;
  let open = skip_space(text, end);
  matches!(text.get(open), Some(';' | '{')).then_some(ModHead { start, name: (name, end), open })
}

pub(crate) fn mods(text: &[char]) -> Vec<ModHead> {
  let (mut found, mut at) = (Vec::new(), 0);
  while at < text.len() {
    match is_word_start(text, at).then(|| mod_at(text, at)).flatten() {
      | Some(head) => {
        at = head.open + 1;
        found.push(head);
      },
      | None => at += 1,
    }
  }
  found
}

/// The place after a label such as `'outer: `, or `at`.
fn label_end(text: &[char], at: usize) -> usize {
  let label = || {
    let end = ident_at(text, starts(text, at, "'").then_some(at + 1)?)?;
    let colon = skip_space(text, end);
    starts(text, colon, ":").then(|| skip_space(text, colon + 1))
  };
  label().unwrap_or(at)
}

/// Whether an item or an expression that ends with its braces starts at `at`, such as `fn` or `if`.
fn is_keyword_block(text: &[char], at: usize) -> bool {
  let mut at = visibility_end(text, at).unwrap_or(at);
  loop {
    let end = word_end(text, at);
    if is_one_of(text, at, end, &BLOCK_WORDS) {
      return true;
    }
    if !is_one_of(text, at, end, &ITEM_MODIFIERS) {
      return false;
    }
    let Some(next) = some_space(text, end) else { return false };
    at = next;
  }
}

/// Whether braces open at `at`, alone or after `async`, `const`, `extern` or the `!` of a macro.
fn is_brace_block(text: &[char], at: usize) -> bool {
  let opens = |at: usize| starts(text, at, "{");
  let word = |word: &str| starts(text, at, word).then_some(at + word.len());
  let after_async = word("async").and_then(|end| some_space(text, end)).is_some_and(|next| {
    let moved = starts(text, next, "move").then(|| some_space(text, next + 4)).flatten();
    opens(next) || moved.is_some_and(opens)
  });
  let after_keyword = ["const", "extern"].into_iter().filter_map(word).any(|end| opens(skip_space(text, end)));
  opens(at) || after_async || after_keyword || is_macro_block(text, at)
}

/// Whether `path::name! {` or `name! other {` is at `at`.
fn is_macro_block(text: &[char], mut at: usize) -> bool {
  while let Some(end) = ident_at(text, at) {
    let next = skip_space(text, end);
    if starts(text, next, "::") {
      at = skip_space(text, next + 2);
      continue;
    }
    if !starts(text, next, "!") {
      return false;
    }
    let body = skip_space(text, next + 1);
    let named = ident_at(text, body).map(|end| skip_space(text, end));
    return starts(text, named.unwrap_or(body), "{");
  }
  false
}

fn is_block_like(text: &[char], at: usize) -> bool {
  let at = label_end(text, at);
  is_keyword_block(text, at) || is_brace_block(text, at)
}

/// What ends the pattern of a `for`, `if let` or `while let`. Its braces are no body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PatternEnd {
  In,
  Assignment,
}

fn pattern_end(text: &[char], at: usize) -> Option<PatternEnd> {
  let at = label_end(text, at);
  if word_at(text, at, "for").is_some() {
    return Some(PatternEnd::In);
  }
  let condition = word_at(text, at, "if").or_else(|| word_at(text, at, "while"))?;
  word_at(text, some_space(text, condition)?, "let").map(|_| PatternEnd::Assignment)
}

fn is_assignment(text: &[char], at: usize) -> bool {
  text[at] == '=' && !matches!(text.get(at + 1), Some('=' | '>')) && !matches!(text[at - 1], '=' | '!' | '<' | '>')
}

/// Whether `<` comes after `::` or a name, and not after a number or an operator.
fn opens_generics(text: &[char], at: usize) -> bool {
  let word = (0..at).rev().take_while(|&place| is_word(text[place])).last().unwrap_or(at);
  let before = (0..at).rev().find(|&place| !is_space(text[place])).unwrap_or(0);
  before > 0 && starts(text, before - 1, "::") || word < at && !text[word].is_ascii_digit()
}

/// The `|` that closes the parameters of a closure opened at `open`.
fn closing_pipe(text: &[char], open: usize) -> Option<usize> {
  let mut at = open + 1;
  while let Some(c) = text.get(at) {
    match c {
      | '|' => return Some(at),
      | ')' | ']' | '}' | ';' => return None,
      | '(' | '[' | '{' => at = matching(text, at) + 1,
      | _ => at += 1,
    }
  }
  None
}

/// Reads on from an attribute to the end of what it applies to.
struct Extent<'a> {
  text:       &'a [char],
  /// The attribute is on something that ends with its braces.
  block_like: bool,
  /// The attribute is on an expression or a match arm, which a comma ends.
  comma_ends: bool,
  pattern:    Option<PatternEnd>,
  generics:   usize,
  /// Braces here would belong to an expression.
  expression: bool,
  /// `=>` came last.
  arrow:      bool,
}

enum Step {
  Next(usize),
  End(usize),
}

impl<'a> Extent<'a> {
  fn new(text: &'a [char], start: usize) -> Self {
    let block_like = is_block_like(text, start);
    Self {
      text,
      block_like,
      comma_ends: !block_like && word_at(text, start, "let").is_none(),
      pattern: if block_like { pattern_end(text, start) } else { None },
      generics: 0,
      expression: !block_like,
      arrow: false,
    }
  }

  fn step(&mut self, at: usize) -> Step {
    let c = self.text[at];
    if is_space(c) {
      return Step::Next(at + 1);
    }
    let after_arrow = core::mem::take(&mut self.arrow);
    if is_word(c) {
      return Step::Next(self.pass_word(at));
    }
    match c {
      | ')' | ']' | '}' => Step::End(at),
      | ';' => Step::End(at + 1),
      | ',' if self.comma_ends && self.generics == 0 => Step::End(at + 1),
      | '(' | '[' => Step::Next(self.pass_group(at)),
      | '{' if !after_arrow && self.is_header() => Step::Next(self.pass_group(at)),
      | '{' => self.pass_body(at),
      | _ => Step::Next(self.pass_operator(at, c)),
    }
  }

  /// Whether the body of the item is still to come.
  fn is_header(&self) -> bool {
    self.generics > 0 || self.pattern.is_some() || self.expression || !self.block_like
  }

  fn pass_word(&mut self, at: usize) -> usize {
    let end = word_end(self.text, at);
    if self.pattern == Some(PatternEnd::In) && is_one_of(self.text, at, end, &["in"]) {
      self.pattern = None;
    }
    if !is_one_of(self.text, at, end, &BLOCK_MODIFIERS) {
      self.expression = is_one_of(self.text, at, end, &EXPRESSION_WORDS);
    }
    end
  }

  fn pass_group(&mut self, at: usize) -> usize {
    self.expression = false;
    matching(self.text, at) + 1
  }

  fn pass_body(&mut self, at: usize) -> Step {
    let end = matching(self.text, at) + 1;
    if self.block_like && word_at(self.text, skip_space(self.text, end), "else").is_some() {
      self.expression = false;
      Step::Next(end)
    } else {
      Step::End(end)
    }
  }

  fn pass_operator(&mut self, at: usize, c: char) -> usize {
    let previous = self.text[at - 1];
    if starts(self.text, at, "||") {
      self.expression = true;
      return at + 2;
    }
    if c == '|' && self.expression {
      if let Some(close) = closing_pipe(self.text, at) {
        return close + 1;
      }
    }
    if c == '<' && opens_generics(self.text, at) {
      self.generics += 1;
    } else if c == '>' && !matches!(previous, '-' | '=') && self.generics > 0 {
      self.generics -= 1;
      self.expression = false;
    } else if starts(self.text, at, "=>") && !self.block_like {
      self.arrow = true;
      return at + 2;
    } else if !matches!(c, ':' | '\'') {
      if self.pattern == Some(PatternEnd::Assignment) && is_assignment(self.text, at) {
        self.pattern = None;
      }
      self.expression = c != '?' && !(c == '!' && previous.is_alphanumeric());
    }
    at + 1
  }
}

/// The end of the item, statement, block or match arm that an outer attribute applies to.
fn attributed_end(masked: &[char], attribute_end: usize) -> usize {
  let mut at = skip_outer_attributes(masked, attribute_end);
  let mut extent = Extent::new(masked, at);
  while at < masked.len() {
    match extent.step(at) {
      | Step::Next(next) => at = next,
      | Step::End(end) => return end,
    }
  }
  masked.len()
}

fn disabled_spans(masked: &[char]) -> Vec<(usize, usize)> {
  let mut spans = Vec::new();
  for start in 0..masked.len() {
    let Some(bracket) = attribute_bracket(masked, start, AttributeForm::Outer) else { continue };
    let end = matching(masked, bracket) + 1;
    if is_disabling(&masked[..end], bracket) {
      spans.push((attributes_start(masked, start), attributed_end(masked, end)));
    }
  }
  for head in mods(masked) {
    if masked[head.open] == '{' && is_disabled_inside(masked, head.open + 1) {
      spans.push((head.open, matching(masked, head.open) + 1));
    }
  }
  spans
}

/// Blanks out everything that no build has. Every place and every line stay.
pub fn blank_disabled_code(mut masked: Vec<char>) -> Vec<char> {
  let spans = if is_disabled_inside(&masked, 0) { vec![(0, masked.len())] } else { disabled_spans(&masked) };
  for (start, end) in spans {
    blank(&mut masked, start, end);
  }
  masked
}
