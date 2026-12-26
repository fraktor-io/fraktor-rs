// SPDX-License-Identifier: Apache-2.0
//! One violation, printed as `file:line: error[qnt-spec-lint/<rule>]: <message>` with a fix.

use std::fmt::{Display, Formatter, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Diagnostic {
  pub(super) file:    String,
  pub(super) line:    usize,
  pub(super) rule:    &'static str,
  pub(super) message: String,
  pub(super) help:    String,
}

impl Display for Diagnostic {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    let Self { file, line, rule, message, help } = self;
    write!(f, "{file}:{line}: error[qnt-spec-lint/{rule}]: {message}\n  help: {help}")
  }
}

/// The violations of one file.
pub(super) struct Findings<'a> {
  file:  &'a str,
  found: Vec<Diagnostic>,
}

impl<'a> Findings<'a> {
  pub(super) fn new(file: &'a str) -> Self {
    Self { file, found: vec![] }
  }

  pub(super) fn add(&mut self, line: usize, rule: &'static str, message: impl Into<String>, help: impl Into<String>) {
    self.found.push(Diagnostic { file: self.file.into(), line, rule, message: message.into(), help: help.into() });
  }

  /// The violations in the order of their lines.
  pub(super) fn finish(mut self) -> Vec<Diagnostic> {
    self.found.sort_by_key(|diagnostic| diagnostic.line);
    self.found
  }
}
