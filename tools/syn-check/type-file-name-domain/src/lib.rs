// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Compare the entire leaf with the normalized filename, including its extension.
pub fn wrong_name(leaf: &[u8], full: &[u8]) -> bool {
  if leaf.len() == full.len() {
    let mut i = 0;
    let mut mismatch = false;
    while i < leaf.len() {
      if leaf[i] != full[i] {
        mismatch = true;
      }
      i += 1;
    }
    mismatch
  } else {
    true
  }
}

/// Configured failure severity for filename findings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
  Warn,
  Error,
}

/// Outcome of one filename finding under the configured severity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finding {
  Clean,
  Warning,
  Error,
}

/// Classify one filename mismatch under the configured severity.
pub fn classify(wrong: bool, severity: Severity) -> Finding {
  if !wrong {
    return Finding::Clean;
  }
  match severity {
    | Severity::Warn => Finding::Warning,
    | Severity::Error => Finding::Error,
  }
}
