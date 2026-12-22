// SPDX-License-Identifier: Apache-2.0
//! Whether a benchmark run may be shown as a results table (#2253).
//!
//! A table is shown only for a run that succeeded and measured every expected case, so a partial
//! result can never read as a complete one.

/// What was found for one expected case. Times are picoseconds per batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reading {
  /// The case wrote no estimate.
  Missing,
  /// The estimate exists but could not be read.
  Malformed,
  /// The median of the batch time with the bounds of its confidence interval.
  Measured { batch: u64, lower: u64, median: u64, upper: u64 },
}

/// Whether one case can fill its cell of the table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CaseVerdict {
  Usable,
  Missing,
  Malformed,
  /// The batch holds no element, so there is no time per element.
  EmptyBatch,
  /// The lower bound is zero, so there is no rate.
  ZeroTime,
  /// The bounds do not enclose the median.
  MedianOutsideInterval,
}

/// Whether the run can be shown, or the first reason it cannot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReportVerdict {
  Table,
  /// The benchmark command did not succeed, whatever it wrote before it stopped.
  RunFailed,
  /// The run measured a case that the table has no cell for.
  UnexpectedCase,
  /// No case is expected, or at least one expected case is not usable.
  Incomplete,
}

/// Judges one case.
pub fn judge(reading: Reading) -> CaseVerdict {
  match reading {
    | Reading::Missing => CaseVerdict::Missing,
    | Reading::Malformed => CaseVerdict::Malformed,
    | Reading::Measured { batch, lower, median, upper } => {
      if batch == 0 {
        CaseVerdict::EmptyBatch
      } else if lower == 0 {
        CaseVerdict::ZeroTime
      } else if median < lower || upper < median {
        CaseVerdict::MedianOutsideInterval
      } else {
        CaseVerdict::Usable
      }
    },
  }
}

/// Every reading is usable.
pub fn all_usable(readings: &[Reading]) -> bool {
  let mut i = 0;
  while i < readings.len() {
    match judge(readings[i]) {
      | CaseVerdict::Usable => {},
      | _ => return false,
    }
    i += 1;
  }
  true
}

/// Judges the run: `readings` holds one entry for each expected case.
pub fn report(run_succeeded: bool, unexpected_case: bool, readings: &[Reading]) -> ReportVerdict {
  if !run_succeeded {
    ReportVerdict::RunFailed
  } else if unexpected_case {
    ReportVerdict::UnexpectedCase
  } else if readings.is_empty() || !all_usable(readings) {
    ReportVerdict::Incomplete
  } else {
    ReportVerdict::Table
  }
}
