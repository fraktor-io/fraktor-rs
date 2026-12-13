use crate::domain::{Count, RecordList};

/// The `cases` mapping of a node. A node whose `cases` is not a mapping has
/// no `CaseFacts`; `rollup.mapping` then reads every field as missing.
#[derive(Clone, Copy, Debug)]
pub struct CaseFacts {
  pub total:           Count,
  pub ported:          Count,
  pub passing:         Count,
  pub excluded:        RecordList,
  pub not_built:       RecordList,
  /// A non-blank name appears in both `excluded` and `not_built`.
  pub cross_duplicate: bool,
}

impl CaseFacts {
  /// `rollup.mapping(value)` of a value that is not a mapping.
  pub fn empty() -> CaseFacts {
    CaseFacts {
      total:           Count::Missing,
      ported:          Count::Missing,
      passing:         Count::Missing,
      excluded:        RecordList::Missing,
      not_built:       RecordList::Missing,
      cross_duplicate: false,
    }
  }
}
