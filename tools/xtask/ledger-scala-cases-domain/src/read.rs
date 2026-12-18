// SPDX-License-Identifier: Apache-2.0
//! Folding the line verdicts of a Scala original into its cases: the blocks the lines open and
//! close, the bindings in scope, and the heading each case sits under.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};

use crate::{
  bound::StepsPerCharacter,
  decision::{file_outcome, FileOutcome},
  lines::{line_verdicts, LineKind, LineVerdict},
  ReadCases, ScalaCases,
};

/// A heading block that is open, and the brace depth outside it.
struct OpenHeading {
  heading:      String,
  /// The heading's index in `Fold::headings`, given at the block's first case.
  index:        Option<usize>,
  parent_depth: i64,
}

/// A name declared at `depth`. Its value is in `Fold::values`.
struct Binding {
  name:  String,
  depth: i64,
}

#[derive(Default)]
struct Fold {
  require_heading: bool,
  found:           Vec<(Option<usize>, String)>,
  /// Each heading that holds a case, once.
  headings:        Vec<String>,
  indices:         BTreeMap<String, usize>,
  depth:           i64,
  stack:           Vec<OpenHeading>,
  bindings:        Vec<Binding>,
  /// For each name in scope, the value of each of its bindings, the innermost last: the string
  /// literal it is bound to, or `None`. A heading resolves each term with one lookup.
  values:          BTreeMap<String, Vec<Option<String>>>,
}

pub(crate) fn read(text: &str, require_heading: bool, bound: StepsPerCharacter) -> ScalaCases {
  let lines = line_verdicts(text, bound);
  let mut fold = Fold { require_heading, ..Fold::default() };
  for (index, verdict) in lines.verdicts.into_iter().enumerate() {
    if let Err(reason) = fold.line(index + 1, verdict) {
      return ScalaCases::Unreadable(reason);
    }
  }
  if let Some(reason) = lines.unread {
    return ScalaCases::Unreadable(reason);
  }
  let found = fold.found.len();
  let cases: BTreeSet<(Option<usize>, String)> = fold.found.into_iter().collect();
  match file_outcome(found, cases.len()) {
    | FileOutcome::Read => ScalaCases::Read(ReadCases { headings: fold.headings, cases }),
    | FileOutcome::DeclaredTwice => ScalaCases::Unreadable(String::from("a case declared twice")),
    | FileOutcome::NoCase => ScalaCases::Unreadable(String::from(
      "no case is declared in the file (inherited or generated cases are not counted)",
    )),
  }
}

impl Fold {
  fn close_scopes(&mut self) {
    while self.stack.last().is_some_and(|open| self.depth <= open.parent_depth) {
      self.stack.pop();
    }
    while self.bindings.last().is_some_and(|binding| binding.depth > self.depth) {
      let Some(binding) = self.bindings.pop() else { break };
      if let Some(values) = self.values.get_mut(&binding.name) {
        values.pop();
      }
    }
  }

  fn line(&mut self, number: usize, verdict: LineVerdict) -> Result<(), String> {
    for _ in 0..verdict.closes_first {
      self.depth -= 1;
      self.close_scopes();
    }
    if let Some((name, value)) = verdict.binding {
      self.values.entry(name.clone()).or_default().push(value);
      self.bindings.push(Binding { name, depth: self.depth });
    }
    match verdict.kind {
      | LineKind::Heading { terms, keyword } => {
        if !self.stack.is_empty() {
          return Err(format!("line {number}: a nested heading"));
        }
        let heading = self.resolve(&terms, keyword);
        self.stack.push(OpenHeading { heading, index: None, parent_depth: self.depth });
      },
      | LineKind::Case { name } => {
        let heading = self.heading_index();
        if heading.is_none() && self.require_heading {
          return Err(format!("line {number}: a case outside a heading block"));
        }
        self.found.push((heading, name));
      },
      | LineKind::Plain => {},
    }
    self.depth += verdict.depth_change;
    self.close_scopes();
    Ok(())
  }

  /// The index of the open heading block's heading, given once per block: two blocks with the
  /// same heading text share one index, so a case declared in both is found twice.
  fn heading_index(&mut self) -> Option<usize> {
    let open = self.stack.last_mut()?;
    if open.index.is_none() {
      let next = self.headings.len();
      let index = *self.indices.entry(open.heading.clone()).or_insert(next);
      if index == next {
        self.headings.push(open.heading.clone());
      }
      open.index = Some(index);
    }
    open.index
  }

  /// Resolve a heading against the string literal bindings in scope.
  fn resolve(&self, terms: &[String], keyword: &str) -> String {
    let mut resolved = String::new();
    for term in terms {
      if term.len() >= 2 && term.starts_with('"') && term.ends_with('"') {
        resolved.push_str(&term[1..term.len() - 1]);
      } else if let Some(Some(value)) = self.values.get(term.as_str()).and_then(|values| values.last()) {
        resolved.push_str(value);
      } else {
        return format!("{} {keyword}", terms.join(" + "));
      }
    }
    format!("{resolved} {keyword}")
  }
}
