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
  /// The correspondence theorem belongs to a tracked Lean target under `tools/lean/targets/`
  /// built by `Lean Verify` (`default_target` is not `false`, its root modules are tracked,
  /// its `lean_paths` owns the theorem file, and its `rust_paths` or dependencies cover the
  /// Rust file).
  pub theorem_target: bool,
  /// That Lean target declares a tracked `axioms_file` whose `#print axioms` audit covers
  /// `correspondence_theorem.symbol`.
  pub theorem_axiom_audit: bool,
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
  MissingTheoremTarget,
  MissingTheoremAxiomAudit,
}

/// Decides whether one domain-primitive catalogue entry references an existing Rust type,
/// Lean predicate, and correspondence theorem built and axiom-audited by `Lean Verify`.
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
  if !entry.theorem_target {
    return Verdict::MissingTheoremTarget;
  }
  if !entry.theorem_axiom_audit {
    return Verdict::MissingTheoremAxiomAudit;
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
      | Verdict::MissingTheoremTarget => "missing-theorem-target",
      | Verdict::MissingTheoremAxiomAudit => "missing-theorem-axiom-audit",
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
