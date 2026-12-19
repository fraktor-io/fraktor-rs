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
  /// The script exits 0 after the scan failed.
  Status,
}

/// Diagnose a script that does not run one full scan of every crate and the examples and return its status.
pub fn syn_scan_fault(one: bool, all_rules: bool, options: bool, paths: bool, status: bool) -> Option<SynScanFault> {
  match (one, all_rules, options, paths, status) {
    | (false, ..) => Some(SynScanFault::Count),
    | (_, false, ..) => Some(SynScanFault::Rules),
    | (_, _, false, ..) => Some(SynScanFault::Options),
    | (_, _, _, false, _) => Some(SynScanFault::Paths),
    | (_, _, _, _, false) => Some(SynScanFault::Status),
    | (true, true, true, true, true) => None,
  }
}
