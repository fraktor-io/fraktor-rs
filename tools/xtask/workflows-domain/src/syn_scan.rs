// SPDX-License-Identifier: Apache-2.0
//! The structural scan that `scripts/syn_check.sh` runs for CI and `scripts/check_pr.sh` (#1873).

/// The first property of the scan that differs from the reviewed one.
pub enum SynScanFault {
  /// The script does not run exactly one scan.
  Count,
  /// The scan selects rules with `--rules` instead of running every default rule.
  Rules,
  /// The scan passes options other than `--format text`.
  Options,
  /// The scan paths are not every `crates/*` directory and `examples`.
  Paths,
  /// The script exits with another status than the failed scan.
  Status,
  /// The script differs from the reviewed one in a way the runs did not reach.
  Digest,
}

/// Diagnose a script that does not run one full scan of every crate and the examples, return its
/// status in every run, and match the reviewed digest.
pub fn syn_scan_fault(
  one: bool,
  all_rules: bool,
  options: bool,
  paths: bool,
  status: bool,
  reviewed: bool,
) -> Option<SynScanFault> {
  match (one, all_rules, options, paths, status, reviewed) {
    | (false, ..) => Some(SynScanFault::Count),
    | (_, false, ..) => Some(SynScanFault::Rules),
    | (_, _, false, ..) => Some(SynScanFault::Options),
    | (_, _, _, false, ..) => Some(SynScanFault::Paths),
    | (_, _, _, _, false, _) => Some(SynScanFault::Status),
    | (_, _, _, _, _, false) => Some(SynScanFault::Digest),
    | (true, true, true, true, true, true) => None,
  }
}
