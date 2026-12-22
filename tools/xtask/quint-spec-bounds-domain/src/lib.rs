// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Judges the size of one Quint spec against the ceiling and its row in the list of oversized
//! specs (Refs #2222). The master is `tools/xtask/specs/quint_spec_bounds.qnt`.

/// The most lines a spec without a row may have.
pub const CEILING: u32 = 600;

/// The caps of the rows are multiples of this.
pub const STEP: u32 = 50;

/// The same spec in the commit a change starts from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Base {
  /// There is no such commit, as in the scheduled run on `main`.
  Unknown,
  /// The commit has no spec of this name.
  Absent,
  Present {
    lines: u32,
    cap:   Option<u32>,
  },
}

/// The size of one spec, with the cap of its row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpecSize {
  pub lines: u32,
  pub cap:   Option<u32>,
  pub base:  Base,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// The cap is not a multiple of `STEP` above `CEILING`.
  MalformedRow,
  /// The spec has a row but does not exceed `CEILING`.
  NeedlessRow,
  /// The base has no such row.
  NewRow,
  /// The cap is above that of the base.
  RaisedRow,
  /// The spec has a row and more lines than in the base.
  Grown,
  /// The spec fits a cap that is at least one `STEP` lower.
  LooseRow,
  /// The spec exceeds its limit.
  TooLong,
  /// The spec exceeds its limit as it did in the base, and has not grown.
  Inherited,
  /// The spec is within the cap of its row, and has not grown if there is a base.
  Listed,
  /// The spec is within `CEILING`.
  Within,
}

/// The most lines a spec with this row may have.
pub fn limit(cap: Option<u32>) -> u32 {
  match cap {
    | Some(cap) => cap,
    | None => CEILING,
  }
}

fn is_inherited(size: SpecSize) -> bool {
  match size.base {
    | Base::Present { lines, cap } => lines > limit(cap) && size.lines <= lines && limit(size.cap) == limit(cap),
    | Base::Unknown | Base::Absent => false,
  }
}

fn row_verdict(lines: u32, cap: u32, base: Base) -> Verdict {
  if cap <= CEILING || !cap.is_multiple_of(STEP) {
    return Verdict::MalformedRow;
  }
  if lines <= CEILING {
    return Verdict::NeedlessRow;
  }
  match base {
    | Base::Absent | Base::Present { cap: None, .. } => return Verdict::NewRow,
    | Base::Present { cap: Some(base_cap), .. } if cap > base_cap => return Verdict::RaisedRow,
    | Base::Present { lines: base_lines, .. } if lines > base_lines => return Verdict::Grown,
    | Base::Unknown | Base::Present { .. } => {},
  }
  if lines <= cap && cap - lines >= STEP {
    Verdict::LooseRow
  } else {
    Verdict::Listed
  }
}

/// Judges one spec. A wrong row is reported before the size.
pub fn verdict(size: SpecSize) -> Verdict {
  let within = match size.cap {
    | Some(cap) => row_verdict(size.lines, cap, size.base),
    | None => Verdict::Within,
  };
  match within {
    | Verdict::Listed | Verdict::Within if size.lines > limit(size.cap) => {
      if is_inherited(size) {
        Verdict::Inherited
      } else {
        Verdict::TooLong
      }
    },
    | other => other,
  }
}

/// Whether the check may exit 0 with this verdict.
pub fn passes(verdict: Verdict) -> bool {
  matches!(verdict, Verdict::Inherited | Verdict::Listed | Verdict::Within)
}

/// Whether a change may have moved a part of a listed spec into a new spec. Nothing compares the
/// depth and the runs of the parts with the original yet, so such a change does not pass.
pub fn is_unchecked_split(listed_shrank: bool, spec_added: bool) -> bool {
  listed_shrank && spec_added
}
