use crate::domain::RecordTally;

/// A `cases.excluded` or `cases.not_built` field.
#[derive(Clone, Copy, Debug)]
pub enum RecordList {
  /// Missing or `null`.
  Missing,
  /// Any other non-list value. `truthy` is Python's `bool(value)`.
  NotList {
    truthy: bool,
  },
  List(RecordTally),
}

impl RecordList {
  pub fn is_truthy(self) -> bool {
    match self {
      | RecordList::Missing => false,
      | RecordList::NotList { truthy } => truthy,
      | RecordList::List(t) => t.len > 0,
    }
  }

  /// `_approved_count`: the count when every record passes, else `None`.
  pub fn strictly_approved_count(self) -> Option<u32> {
    match self {
      | RecordList::Missing => Some(0),
      | RecordList::NotList { .. } => None,
      | RecordList::List(t) => {
        if t.strictly_approved() {
          Some(t.len)
        } else {
          None
        }
      },
    }
  }
}
