// SPDX-License-Identifier: Apache-2.0

/// Which public documentation diagnostics can stay at warning level.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DocAdvisory {
  /// Keep the Cargo invocation's strict lint levels.
  Strict,
  /// Warn about missing Safety sections.
  Safety,
  /// Warn about missing Panics and Safety sections.
  PanicsAndSafety,
  /// Warn about missing documentation, Errors, Panics, and Safety sections.
  All,
}

/// Apply the library's advisory profile to the compilation Cargo selected.
pub fn doc_advisory(profile: DocAdvisory, primary: bool, library: bool, harness: bool) -> DocAdvisory {
  if !primary || !library {
    return DocAdvisory::Strict;
  }
  match profile {
    | DocAdvisory::Strict => DocAdvisory::Strict,
    | _ if harness => DocAdvisory::Safety,
    | _ => profile,
  }
}
