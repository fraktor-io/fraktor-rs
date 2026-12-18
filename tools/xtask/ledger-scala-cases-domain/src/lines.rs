// SPDX-License-Identifier: Apache-2.0
//! What each line of a Scala original declares, as far as the line and the lines before it tell.
//! Nothing here depends on the blocks, headings or bindings the lines open and close; folding the
//! lines into cases is the reader's work.

use alloc::{format, string::String, vec, vec::Vec};

use crate::{
  bound::{Budget, StepsPerCharacter},
  chars::{lstrip, split_lines, strip},
  decision::{line_unread, Carry, LineFacts, Sites},
  declarations::{count_declarations, LineDeclarations},
  grammar, lexer, triple,
};

/// Characters added to the length of the text a matcher reads before its budget is set: a
/// matcher compares up to a few keywords (`protected`, `taggedAs`, `should`) wherever it looks, so
/// even on an empty line it examines a constant number of characters.
const KEYWORD_MARGIN: usize = 16;

/// What a line opens: a heading block, a case, or neither.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LineKind {
  Plain,
  /// `"text" must {` or `"a" + name should {`, with the source of each term.
  Heading {
    terms:   Vec<String>,
    keyword: &'static str,
  },
  /// `"name" in {` and the shapes the reader reads as a case.
  Case {
    name: String,
  },
}

/// What one line declares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineVerdict {
  /// The `}` the line opens with, each closing a block before the rest of the line.
  pub closes_first: usize,
  pub kind:         LineKind,
  /// The name of a `val`, `var` or `def` the line declares, and its value when it is bound to one
  /// string literal.
  pub binding:      Option<(String, Option<String>)>,
  /// The `{` minus the `}` on the line after the ones it opens with.
  pub depth_change: i64,
}

/// The verdicts of the lines read, in order from line 1, and why the next line, or the last one
/// read, cannot be read. When the reason comes after a line's verdict (its matchers for the next
/// line passed the bound), that line's verdict is the last one listed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lines {
  pub verdicts: Vec<LineVerdict>,
  pub unread:   Option<String>,
}

/// The verdict of every line of the Scala source `text` (line breaks already `\n`) read within
/// `bound`, up to the first line that cannot be read.
pub fn line_verdicts(text: &str, bound: StepsPerCharacter) -> Lines {
  let source: Vec<char> = text.chars().collect();
  let blanked = match triple::blank_triple_quoted(&source, bound) {
    | Ok(blanked) => blanked,
    | Err(reason) => return Lines { verdicts: vec![], unread: Some(reason) },
  };
  let mut pass = Pass { bound, in_block: false, carry: Carry::default() };
  let mut verdicts = Vec::new();
  for (index, raw) in split_lines(&blanked.text).into_iter().enumerate() {
    let number = index + 1;
    match pass.line(number, raw, blanked.triple_lines.contains(&number)) {
      | Ok((verdict, Ok(()))) => verdicts.push(verdict),
      | Ok((verdict, Err(reason))) => {
        verdicts.push(verdict);
        return Lines { verdicts, unread: Some(reason) };
      },
      | Err(reason) => return Lines { verdicts, unread: Some(reason) },
    }
  }
  Lines { verdicts, unread: None }
}

/// A line's verdict, and why the reading stops after it, if it does.
type ReadLine = (LineVerdict, Result<(), String>);

/// What the lines before tell about the line being read.
struct Pass {
  bound:    StepsPerCharacter,
  in_block: bool,
  carry:    Carry,
}

impl Pass {
  /// One matcher of the grammar run on `text` within its own budget, or why the line cannot be
  /// read once it spent the budget.
  fn grammar<T>(&self, number: usize, text: &[char], matcher: impl FnOnce(&Budget) -> T) -> Result<T, String> {
    let budget = Budget::new(text.len() + KEYWORD_MARGIN, self.bound);
    let found = matcher(&budget);
    if budget.spent() {
      return Err(format!(
        "line {number}: the reader examined more than {} characters per character of the line",
        self.bound.get()
      ));
    }
    Ok(found)
  }

  /// The declarations on `text`, or why the scan stopped.
  fn declarations(&self, number: usize, text: &[char]) -> Result<usize, String> {
    let text: String = text.iter().collect();
    match count_declarations(&text, self.bound) {
      | LineDeclarations::Counted(count) => Ok(count),
      | LineDeclarations::Exceeded => Err(format!(
        "line {number}: the declaration scan examined more than {} characters per character of the line",
        self.bound.get()
      )),
    }
  }

  /// The line's verdict and whether the line after it can still be read, or why the line cannot
  /// be read.
  fn line(&mut self, number: usize, raw: &[char], has_triple: bool) -> Result<ReadLine, String> {
    let (line, in_block) = lexer::strip_line(raw, self.in_block);
    self.in_block = in_block;
    let blanked = lexer::blank_strings(&line);
    let mut rest = strip(&blanked);
    let mut work = strip(&line);
    let mut closes_first = 0;
    while rest.first() == Some(&'}') {
      closes_first += 1;
      rest = lstrip(&rest[1..]);
      if work.first() == Some(&'}') {
        work = lstrip(&work[1..]);
      }
    }
    let heading = self.grammar(number, work, |b| grammar::heading(b, work))?;
    let case = if heading.is_some() { None } else { self.grammar(number, work, |b| grammar::case(b, work))? };
    let matched_end = heading.as_ref().map(|h| h.end).or(case.as_ref().map(|c| c.1));
    let facts = self.facts(number, work, rest, matched_end)?;
    if line_unread(facts, self.carry) {
      return Err(format!(
        "line {number}: a declaration this parser does not read: {}",
        strip(raw).iter().collect::<String>()
      ));
    }
    let binding = self.grammar(number, work, |b| grammar::binding(b, work, has_triple))?;
    let kind = match (heading, case) {
      | (Some(heading), _) => LineKind::Heading { terms: heading.terms, keyword: heading.keyword },
      | (None, Some((name, _))) => LineKind::Case { name },
      | (None, None) => LineKind::Plain,
    };
    let opened = rest.iter().filter(|c| **c == '{').count() as i64;
    let closed = rest.iter().filter(|c| **c == '}').count() as i64;
    let verdict = LineVerdict { closes_first, kind, binding, depth_change: opened - closed };
    Ok((verdict, self.carry_over(number, rest, facts.matched)))
  }

  /// The facts `line_unread` decides on, read from the line.
  fn facts(
    &self,
    number: usize,
    work: &[char],
    rest: &[char],
    matched_end: Option<usize>,
  ) -> Result<LineFacts, String> {
    let declarations = self.declarations(number, rest)?;
    let residual = match matched_end {
      | Some(end) => lexer::blank_strings(&work[end..]),
      | None => rest.to_vec(),
    };
    let residual_declarations = if matched_end.is_some() { self.declarations(number, &residual)? } else { 0 };
    Ok(LineFacts {
      declarations:          Sites::of(declarations),
      matched:               matched_end.is_some(),
      continuation:          self.grammar(number, rest, |b| grammar::continuation_declaration(b, rest))?,
      opens_with_brace:      rest.first() == Some(&'{'),
      it_should_quote:       self.grammar(number, work, |b| grammar::it_should_quote(b, work))?,
      residual_keyword:      self.grammar(number, &residual, |b| grammar::residual_declaration(b, &residual))?,
      residual_declarations: Sites::of(residual_declarations),
    })
  }

  fn carry_over(&mut self, number: usize, rest: &[char], matched: bool) -> Result<(), String> {
    if rest.is_empty() {
      return Ok(());
    }
    let was_continuable = self.carry.can_continue_decl;
    let has_subject =
      self.grammar(number, rest, |b| grammar::declaration_subject(b, rest))? || self.carry.ended_with_plus;
    let ends_with_keyword = self.grammar(number, rest, |b| grammar::ends_with_heading_keyword(b, rest))?;
    let keyword_line = self.grammar(number, rest, |b| grammar::heading_keyword_line(b, rest))?;
    let last = rest.last().copied();
    self.carry = Carry {
      ended_with_plus:       !matched && last == Some('+'),
      can_continue_decl:     !matched && !matches!(last, Some('{' | '}' | ';')) && has_subject,
      ended_with_heading_kw: !matched && (((has_subject || was_continuable) && ends_with_keyword) || keyword_line),
    };
    Ok(())
  }
}
