// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Pure validation decisions for the domain-primitive catalogue (`ledger/domain-primitives/`) (#1375).

/// Facts read for one `ledger/domain-primitives/<primitive>.json` entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
  /// The entry carries a valid primitive identifier and a non-empty constraint description.
  pub metadata: bool,
  /// The Rust source file is tracked in the repository under `crates/` or `tools/` and matches
  /// the crate and module prefix of the Rust type path.
  pub rust_file: bool,
  /// The Rust source file declares the top-level `struct`, `enum`, or `type` named by `rust.type`.
  pub rust_type: bool,
  /// The Lean predicate file is a tracked `.lean` file under `tools/lean/`.
  pub predicate_file: bool,
  /// The Lean predicate file declares the non-private predicate named by `lean_predicate.symbol`.
  pub predicate_decl: bool,
  /// The correspondence theorem file is a tracked `.lean` file under `tools/lean/`.
  pub theorem_file: bool,
  /// The correspondence theorem file declares the non-private theorem named by
  /// `correspondence_theorem.symbol`.
  pub theorem_decl: bool,
}

/// Decision for one catalogue entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Valid,
  InvalidMetadata,
  MissingRustFile,
  MissingRustType,
  MissingPredicateFile,
  MissingPredicate,
  MissingTheoremFile,
  MissingTheorem,
}

/// Decides whether one domain-primitive catalogue entry references an existing Rust type,
/// Lean predicate, and correspondence theorem.
pub fn verdict(entry: Entry) -> Verdict {
  if !entry.metadata {
    return Verdict::InvalidMetadata;
  }
  if !entry.rust_file {
    return Verdict::MissingRustFile;
  }
  if !entry.rust_type {
    return Verdict::MissingRustType;
  }
  if !entry.predicate_file {
    return Verdict::MissingPredicateFile;
  }
  if !entry.predicate_decl {
    return Verdict::MissingPredicate;
  }
  if !entry.theorem_file {
    return Verdict::MissingTheoremFile;
  }
  if !entry.theorem_decl {
    return Verdict::MissingTheorem;
  }
  Verdict::Valid
}

impl Verdict {
  /// Stable code printed by the CLI and named by the Quint specification.
  pub fn code(self) -> &'static str {
    match self {
      | Verdict::Valid => "valid",
      | Verdict::InvalidMetadata => "invalid-metadata",
      | Verdict::MissingRustFile => "missing-rust-file",
      | Verdict::MissingRustType => "missing-rust-type",
      | Verdict::MissingPredicateFile => "missing-predicate-file",
      | Verdict::MissingPredicate => "missing-predicate",
      | Verdict::MissingTheoremFile => "missing-theorem-file",
      | Verdict::MissingTheorem => "missing-theorem",
    }
  }

  /// Whether the entry passes validation.
  pub fn accepted(self) -> bool {
    matches!(self, Verdict::Valid)
  }
}

/// Facts summarized across the whole `ledger/domain-primitives/` catalogue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Catalogue {
  /// At least one entry file exists under `ledger/domain-primitives/`.
  pub non_empty: bool,
  /// Every entry has a distinct primitive `name`.
  pub unique_names: bool,
  /// Every entry received [`Verdict::Valid`].
  pub all_valid: bool,
}

/// Overall decision for the catalogue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogueVerdict {
  Ok,
  EmptyCatalogue,
  DuplicateName,
  InvalidEntries,
}

/// Decides whether the whole catalogue is non-empty, free of duplicate primitive names,
/// and has all valid entries.
pub fn catalogue_verdict(catalogue: Catalogue) -> CatalogueVerdict {
  if !catalogue.non_empty {
    return CatalogueVerdict::EmptyCatalogue;
  }
  if !catalogue.unique_names {
    return CatalogueVerdict::DuplicateName;
  }
  if !catalogue.all_valid {
    return CatalogueVerdict::InvalidEntries;
  }
  CatalogueVerdict::Ok
}

impl CatalogueVerdict {
  /// Stable code printed by the CLI and named by the Quint specification.
  pub fn code(self) -> &'static str {
    match self {
      | CatalogueVerdict::Ok => "ok",
      | CatalogueVerdict::EmptyCatalogue => "empty-catalogue",
      | CatalogueVerdict::DuplicateName => "duplicate-name",
      | CatalogueVerdict::InvalidEntries => "invalid-entries",
    }
  }

  /// Whether the catalogue check passes.
  pub fn accepted(self) -> bool {
    matches!(self, CatalogueVerdict::Ok)
  }
}

/// A byte that may start a Rust or Lean identifier segment: an ASCII letter or `_`.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn ident_start(byte: u8) -> bool {
  byte == b'_' || (byte >= b'a' && byte <= b'z') || (byte >= b'A' && byte <= b'Z')
}

/// A byte that may continue a Rust identifier segment: one that may start it, or an ASCII digit.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn ident_continue(byte: u8) -> bool {
  ident_start(byte) || (byte >= b'0' && byte <= b'9')
}

/// A non-empty ASCII Rust identifier `[A-Za-z_][A-Za-z0-9_]*`.
pub fn ident(text: &[u8]) -> bool {
  match text.split_first() {
    | None => false,
    | Some((first, rest)) => ident_start(*first) && rest.iter().all(|byte| ident_continue(*byte)),
  }
}

/// A qualified Rust type path of at least two `::`-separated identifiers (`crate::...::Type`).
pub fn rust_type_path(text: &str) -> bool {
  let mut count = 0usize;
  for segment in text.split("::") {
    if !ident(segment.as_bytes()) {
      return false;
    }
    count += 1;
  }
  count >= 2
}

/// A Lean symbol of one or more `.`-separated identifier segments (`Namespace.symbol`).
pub fn lean_symbol(text: &str) -> bool {
  let mut count = 0usize;
  for segment in text.split('.') {
    let bytes = segment.as_bytes();
    let Some((first, rest)) = bytes.split_first() else {
      return false;
    };
    if !ident_start(*first) || !rest.iter().all(|byte| ident_continue(*byte) || *byte == b'\'') {
      return false;
    }
    count += 1;
  }
  count >= 1
}
