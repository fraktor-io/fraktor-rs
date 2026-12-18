// SPDX-License-Identifier: Apache-2.0
//! Counting the ScalaTest declarations on one line, with the number of characters examined.

use alloc::{vec, vec::Vec};

use crate::{
  bound::{within_bound, StepsPerCharacter},
  chars::{is_space, is_word},
  keywords::HEADING_KEYWORDS,
};

/// The declarations the scan found on a line, or that it stopped at its bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineDeclarations {
  /// The declaration sites on the line.
  Counted(usize),
  /// The scan examined more characters than its bound allows for the line.
  Exceeded,
}

/// Count the ScalaTest declaration sites in a string-blanked line: a string literal followed by
/// `in`, `ignore`, a heading keyword with its brace, `taggedAs ... in`, the dot syntax
/// (`"..".can {`), or a single-line concatenation (`"a" + name in ...`).
pub(crate) fn count_declarations(line: &str, bound: StepsPerCharacter) -> LineDeclarations {
  let chars: Vec<char> = line.chars().collect();
  let mut scan = Scan::new(&chars, bound.get());
  let count = scan.declarations();
  if scan.exceeded {
    LineDeclarations::Exceeded
  } else {
    LineDeclarations::Counted(count)
  }
}

const ATOM_STOP: &str = ";{},()+.";
const PAREN_STOP: &str = ";{}()";
const AFTER_SPACE_STOP: &str = "+;{},)]";

/// A result for each position of the line, computed at most once. Every sub-result the scan asks
/// for again is a function of its start position alone, so remembering it keeps the scan
/// linear: a line of string literals each followed by `taggedAs` used to walk to the end of the
/// line once per literal.
struct Memo<T>(Vec<Option<T>>);

impl<T: Copy> Memo<T> {
  fn new(len: usize) -> Self {
    Memo(vec![None; len + 2])
  }

  fn get(&self, i: usize) -> Option<T> {
    self.0.get(i).copied().flatten()
  }

  fn set(&mut self, i: usize, value: T) {
    if let Some(slot) = self.0.get_mut(i) {
      *slot = Some(value);
    }
  }
}

struct Scan<'a> {
  s:         &'a [char],
  bound:     usize,
  steps:     usize,
  exceeded:  bool,
  space_end: Memo<usize>,
  keyword:   Memo<Option<usize>>,
  tagged:    Memo<Option<usize>>,
}

impl<'a> Scan<'a> {
  fn new(s: &'a [char], bound: usize) -> Self {
    let len = s.len();
    Scan {
      s,
      bound,
      steps: 0,
      exceeded: false,
      space_end: Memo::new(len),
      keyword: Memo::new(len),
      tagged: Memo::new(len),
    }
  }

  /// The character at `i`, counted as one examination. Past the bound every examination
  /// reads as the end of the line, so every loop of the scan ends.
  fn at(&mut self, i: usize) -> Option<char> {
    if self.exceeded {
      return None;
    }
    self.steps += 1;
    if !within_bound(self.steps, self.s.len(), self.bound) {
      self.exceeded = true;
      return None;
    }
    self.s.get(i).copied()
  }

  fn is(&mut self, i: usize, c: char) -> bool {
    self.at(i) == Some(c)
  }

  fn starts(&mut self, i: usize, lit: &str) -> bool {
    lit.chars().enumerate().all(|(k, c)| self.is(i + k, c))
  }

  fn skip_space(&mut self, start: usize) -> usize {
    let mut i = start;
    let end = loop {
      if let Some(end) = self.space_end.get(i) {
        break end;
      }
      if !self.at(i).is_some_and(is_space) {
        break i;
      }
      i += 1;
    };
    for k in start..=i {
      self.space_end.set(k, end);
    }
    end
  }

  fn word(&mut self, i: usize, word: &str) -> Option<usize> {
    let end = i + word.len();
    (self.starts(i, word) && !self.at(end).is_some_and(is_word)).then_some(end)
  }

  fn declarations(&mut self) -> usize {
    let (mut count, mut i) = (0, 0);
    while let Some(quote) = (i..self.s.len()).find(|&k| self.is(k, '"')) {
      let (mut pos, mut had_plus) = (quote + 1, false);
      while let Some(end) = self.concat_term(pos) {
        pos = end;
        had_plus = true;
      }
      let after_space = self.skip_space(pos);
      let dot = self.is(pos, '.');
      let found = if had_plus {
        (after_space > pos || dot).then(|| self.declaration_tail(after_space)).flatten()
      } else if after_space > pos {
        self.declaration_tail(after_space)
      } else if dot {
        self.dot_declaration_tail(pos).or_else(|| self.declaration_tail(pos))
      } else {
        None
      };
      count += usize::from(found.is_some());
      i = found.unwrap_or(if had_plus { pos.max(quote + 1) } else { quote + 1 });
    }
    count
  }

  /// One `\s*\+\s*` followed by operand pieces, as the concatenation `"a" + b.c(d) + e`.
  fn concat_term(&mut self, pos: usize) -> Option<usize> {
    let plus = self.skip_space(pos);
    if !self.is(plus, '+') {
      return None;
    }
    let widest = self.skip_space(plus + 1);
    (plus + 1..=widest).rev().find_map(|start| self.operand(start))
  }

  fn operand(&mut self, start: usize) -> Option<usize> {
    let mut end = start;
    while let Some(next) = self.operand_piece(end) {
      end = next;
    }
    (end > start).then_some(end)
  }

  fn operand_piece(&mut self, i: usize) -> Option<usize> {
    let c = self.at(i)?;
    if !is_space(c) && !ATOM_STOP.contains(c) {
      let mut j = i + 1;
      while self.at(j).is_some_and(|c| !is_space(c) && !ATOM_STOP.contains(c)) {
        j += 1;
      }
      return Some(j);
    }
    match c {
      | '.' => {
        let tag = self.skip_space(i + 1);
        self.word(tag, "taggedAs").is_none().then_some(i + 1)
      },
      | '(' => self.parenthesized(i),
      | _ if is_space(c) => {
        let end = self.skip_space(i);
        if !self.ends_operand(end) {
          Some(end)
        } else {
          (end - i >= 2).then_some(end - 1)
        }
      },
      | _ => None,
    }
  }

  /// Whether the text at `i` ends a concatenation operand after white space.
  fn ends_operand(&mut self, i: usize) -> bool {
    self.at(i).is_some_and(|c| AFTER_SPACE_STOP.contains(c))
      || ["taggedAs", "in", "ignore"].iter().any(|w| self.word(i, w).is_some())
      || self.heading_block(i).is_some()
  }

  fn parenthesized(&mut self, open: usize) -> Option<usize> {
    let mut j = open + 1;
    loop {
      match self.at(j) {
        | Some(c) if !PAREN_STOP.contains(c) => j += 1,
        | Some('(') => {
          let mut k = j + 1;
          while self.at(k).is_some_and(|c| !PAREN_STOP.contains(c)) {
            k += 1;
          }
          if !self.is(k, ')') {
            break;
          }
          j = k + 1;
        },
        | _ => break,
      }
    }
    self.is(j, ')').then_some(j + 1)
  }

  fn heading_block(&mut self, i: usize) -> Option<usize> {
    let word = HEADING_KEYWORDS.iter().find(|kw| self.starts(i, kw))?;
    let brace = self.skip_space(i + word.len());
    self.is(brace, '{').then_some(brace + 1)
  }

  /// `(in|ignore)\b` or a heading keyword with its brace.
  fn keyword(&mut self, i: usize) -> Option<usize> {
    if let Some(end) = self.keyword.get(i) {
      return end;
    }
    let end = ["in", "ignore"].iter().find_map(|w| self.word(i, w)).or_else(|| self.heading_block(i));
    self.keyword.set(i, end);
    end
  }

  /// `[[.]taggedAs ... (\s+|.\s*)]keyword` at `i`.
  fn declaration_tail(&mut self, i: usize) -> Option<usize> {
    let dotted = if self.is(i, '.') {
      let tag = self.skip_space(i + 1);
      self.tagged(tag)
    } else {
      None
    };
    dotted.or_else(|| self.tagged(i)).or_else(|| self.keyword(i))
  }

  /// `taggedAs\b[^{;]*?(\s+|\.\s*)keyword` at `i`: the first keyword after the tag, before a
  /// brace or a semicolon.
  fn tagged(&mut self, i: usize) -> Option<usize> {
    let start = self.word(i, "taggedAs")?;
    let mut k = start;
    let end = loop {
      if let Some(end) = self.tagged.get(k) {
        break end;
      }
      if let Some(end) = self.separated_keyword(k) {
        break Some(end);
      }
      match self.at(k) {
        | Some(c) if c != '{' && c != ';' => k += 1,
        | _ => break None,
      }
    };
    for p in start..=k {
      self.tagged.set(p, end);
    }
    end
  }

  fn separated_keyword(&mut self, k: usize) -> Option<usize> {
    let c = self.at(k)?;
    if is_space(c) {
      let w = self.skip_space(k);
      self.keyword(w)
    } else if c == '.' {
      let w = self.skip_space(k + 1);
      self.keyword(w)
    } else {
      None
    }
  }

  fn dot_declaration_tail(&mut self, i: usize) -> Option<usize> {
    if !self.is(i, '.') {
      return None;
    }
    let w = self.skip_space(i + 1);
    self.keyword(w)
  }
}
