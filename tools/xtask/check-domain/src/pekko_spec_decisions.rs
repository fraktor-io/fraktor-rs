// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask qnt-coverage --pekko-specs` without text: which known `*Spec` a citation
//! means, where a test case ends, and whether cited lines reach it (#3006).

/// Lines of a file, both ends included. A reversed range holds no line.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct LineRange {
  pub first: u32,
  pub last:  u32,
}

impl LineRange {
  /// Whether some line is in both ranges.
  pub fn overlaps(self, other: Self) -> bool {
    let first = if self.first < other.first { other.first } else { self.first };
    let last = if self.last < other.last { self.last } else { other.last };
    first <= last
  }
}

/// Whether one of the cited ranges has a line of the case.
pub fn reaches(cited: &[LineRange], case: LineRange) -> bool {
  let mut at = 0;
  while at < cited.len() {
    if cited[at].overlaps(case) {
      return true;
    }
    at += 1;
  }
  false
}

/// What a cited path has in common with one known path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fit {
  /// The cited path is the known one, or that one behind a directory.
  pub whole:  bool,
  /// How many parts agree, from the file name on.
  pub shared: usize,
  /// A path that the same `.qnt` cites is the known one.
  pub beside: bool,
}

/// What a cited path means among the known paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Resolution {
  /// The index of the known path.
  Known(usize),
  /// Several known files fit a short path equally well.
  Ambiguous,
  Unknown,
}

/// The known path that a citation means. A complete path has to be a known one. A shorter one means
/// the path that shares the most, and among equals the only one that is cited beside it.
pub fn pick(complete: bool, fits: &[Fit]) -> Resolution {
  if complete {
    return first_whole(fits);
  }
  let most = most_shared(fits);
  if most == 0 {
    return Resolution::Unknown;
  }
  if let Some(only) = sole(fits, most, false) {
    return Resolution::Known(only);
  }
  match sole(fits, most, true) {
    | Some(only) => Resolution::Known(only),
    | None => Resolution::Ambiguous,
  }
}

fn first_whole(fits: &[Fit]) -> Resolution {
  let mut at = 0;
  while at < fits.len() {
    if fits[at].whole {
      return Resolution::Known(at);
    }
    at += 1;
  }
  Resolution::Unknown
}

fn most_shared(fits: &[Fit]) -> usize {
  let mut most = 0;
  let mut at = 0;
  while at < fits.len() {
    if most < fits[at].shared {
      most = fits[at].shared;
    }
    at += 1;
  }
  most
}

/// The only path that shares `most`, or the only one of them cited beside it.
fn sole(fits: &[Fit], most: usize, beside: bool) -> Option<usize> {
  let mut found = None;
  let mut at = 0;
  while at < fits.len() {
    if fits[at].shared == most && (!beside || fits[at].beside) {
      if found.is_some() {
        return None;
      }
      found = Some(at);
    }
    at += 1;
  }
  found
}

/// What the braces of one line do to the blocks around it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Braces {
  /// The `}` that the line begins with.
  pub closes_first: usize,
  /// The `{` minus the `}` on the rest of the line.
  pub depth_change: i64,
}

/// The index of the line that closes the block opened on line `opened`, or of the last line when
/// none does.
///
/// The depth counts from the block, so what surrounds it does not matter. `i128` holds it for every
/// slice: each line adds less than 2^63.
pub fn closing_line(lines: &[Braces], opened: usize) -> usize {
  let mut at = opened;
  if at >= lines.len() {
    return at;
  }
  let mut depth = lines[at].depth_change as i128;
  while depth > 0 && at < lines.len() - 1 {
    at += 1;
    // A block is closed on the line of its brace, so that line still belongs to it.
    depth -= lines[at].closes_first as i128;
    if depth > 0 {
      depth += lines[at].depth_change as i128;
    }
  }
  at
}
