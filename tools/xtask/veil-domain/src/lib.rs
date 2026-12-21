// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Whether Veil checks the `veil` entry of a `quint-verify/<spec>.json`, and how (#1353).

/// Facts about the `veil` entry of one registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
  /// Every name the entry gives Quint is one: `main`, `invariant` and each of `invariants` are
  /// [`name`]s, and `spec` is a [`spec_path`]. A value that reads as an option, such as
  /// `--trust-smt`, is none of them.
  pub names:      bool,
  /// The entry names a proof file.
  pub proof:      bool,
  /// The entry names at least one invariant for the proof file to prove.
  pub invariants: bool,
  /// The proof file is a `.lean` file directly under `tools/lean-veil/`.
  pub in_dir:     bool,
  /// The proof file is tracked.
  pub tracked:    bool,
  /// An invariant to prove is named `invariant`. Veil reserves the word, and Quint 0.35.0
  /// writes the obligations of `--proofs` without escaping it.
  pub reserved:   bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// Model-check the registered invariant.
  ModelCheck,
  /// Model-check the registered invariant and check the kernel proofs of the proof file.
  Prove,
  InvalidName,
  InvariantsWithoutProof,
  ProofWithoutInvariants,
  OutsideDir,
  MissingProof,
  ReservedInvariant,
}

/// Rejects an entry whose proof file Veil would not check, or would check against nothing.
pub fn verdict(entry: Entry) -> Verdict {
  if !entry.names {
    return Verdict::InvalidName;
  }
  if !entry.proof {
    if entry.invariants {
      return Verdict::InvariantsWithoutProof;
    }
    return Verdict::ModelCheck;
  }
  if !entry.invariants {
    return Verdict::ProofWithoutInvariants;
  }
  if !entry.in_dir {
    return Verdict::OutsideDir;
  }
  if !entry.tracked {
    return Verdict::MissingProof;
  }
  if entry.reserved {
    return Verdict::ReservedInvariant;
  }
  Verdict::Prove
}

impl Verdict {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    match self {
      | Verdict::ModelCheck => "model-check",
      | Verdict::Prove => "prove",
      | Verdict::InvalidName => "invalid-name",
      | Verdict::InvariantsWithoutProof => "invariants-without-proof",
      | Verdict::ProofWithoutInvariants => "proof-without-invariants",
      | Verdict::OutsideDir => "proof-outside-dir",
      | Verdict::MissingProof => "missing-proof",
      | Verdict::ReservedInvariant => "reserved-invariant",
    }
  }

  /// The entry is checked: model-checked, and proved too for `Prove`.
  pub fn checked(self) -> bool {
    matches!(self, Verdict::ModelCheck | Verdict::Prove)
  }
}

/// A byte that may begin a Quint name: an ASCII letter or `_`. `-` is not one, so a name never
/// reads as a command-line option.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn name_start(byte: u8) -> bool {
  byte == b'_' || (byte >= b'a' && byte <= b'z') || (byte >= b'A' && byte <= b'Z')
}

/// A byte that may follow the first one of a Quint name: one that may begin it, or an ASCII digit.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn name_continue(byte: u8) -> bool {
  name_start(byte) || (byte >= b'0' && byte <= b'9')
}

/// A Quint name, `[A-Za-z_][A-Za-z0-9_]*`.
pub fn name(text: &[u8]) -> bool {
  match text.split_first() {
    | None => false,
    | Some((first, rest)) => name_start(*first) && rest.iter().all(|byte| name_continue(*byte)),
  }
}

/// A spec path that Quint reads as its input, never as an option: it ends in `.qnt`, and its first
/// byte is neither `-` nor ASCII whitespace.
pub fn spec_path(text: &[u8]) -> bool {
  text.first().is_some_and(|byte| *byte != b'-' && !byte.is_ascii_whitespace()) && text.ends_with(b".qnt")
}

/// The event that started a workflow run, as the hourly Veil run reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
  Schedule,
  Dispatch,
  Other,
}

/// Facts about one workflow run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
  /// The run's ref is exactly `refs/heads/main`. GitHub compares strings in expressions without
  /// case, so a YAML gate would also admit `refs/heads/Main`, another branch.
  pub main:    bool,
  pub trigger: Trigger,
}

/// The hourly Veil run starts only on a schedule or a dispatch of `main` itself (#1353).
pub fn hourly(run: Run) -> bool {
  if !run.main {
    return false;
  }
  match run.trigger {
    | Trigger::Schedule | Trigger::Dispatch => true,
    | Trigger::Other => false,
  }
}

/// `refs/heads/main` exactly: a ref in another letter case names another branch.
pub fn main_ref(git_ref: &[u8]) -> bool {
  git_ref == b"refs/heads/main"
}

/// The trigger of a GitHub Actions event name, compared exactly.
pub fn trigger(event: &[u8]) -> Trigger {
  match event {
    | b"schedule" => Trigger::Schedule,
    | b"workflow_dispatch" => Trigger::Dispatch,
    | _ => Trigger::Other,
  }
}
