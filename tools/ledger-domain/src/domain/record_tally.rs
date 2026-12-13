/// What the rules need to know about one list of case records
/// (`cases.excluded` or `cases.not_built`).
#[derive(Clone, Copy, Debug)]
pub struct RecordTally {
  pub len:             u32,
  /// Records that fail `excluded_approvals.is_valid_case_record`, the one rule
  /// `rollup.py` and `ledger_case_fields._approved_names` share (#1611).
  pub invalid:         u32,
  /// Two mappings with non-blank names share the stripped name.
  pub duplicate_names: bool,
}

impl RecordTally {
  /// `_approved_count` is not `None`.
  pub fn strictly_approved(self) -> bool {
    self.invalid == 0 && !self.duplicate_names
  }
}
