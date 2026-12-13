use crate::domain::{CaseFacts, Count, CountProblems, NodeFacts, RecordList, Status};

/// The problems `rollup.not_built_problems` reports for one node, one field
/// per message. A `u32` field counts a message reported once per record.
#[derive(Clone, Copy, Debug)]
pub struct RollupProblems {
  pub triage_not_mapping:          bool,
  pub cases_not_mapping:           bool,
  pub triage_kind_not_not_built:   bool,
  pub triage_reason_blank:         bool,
  pub not_built_empty:             bool,
  pub ported_not_zero:             bool,
  pub passing_not_zero:            bool,
  pub total_not_positive:          bool,
  pub total_differs_from_records:  bool,
  pub excluded_on_not_built_node:  bool,
  pub not_built_not_list:          bool,
  pub invalid_not_built:           u32,
  pub not_built_duplicate:         bool,
  pub excluded_not_list:           bool,
  pub unapproved_excluded:         u32,
  pub excluded_duplicate:          bool,
  pub cross_duplicate:             bool,
  pub negative_counts:             bool,
  pub ported_differs_from_passing: bool,
  pub sum_mismatch:                bool,
  pub counts_not_integers:         bool,
}

impl RollupProblems {
  pub fn clean() -> RollupProblems {
    RollupProblems {
      triage_not_mapping:          false,
      cases_not_mapping:           false,
      triage_kind_not_not_built:   false,
      triage_reason_blank:         false,
      not_built_empty:             false,
      ported_not_zero:             false,
      passing_not_zero:            false,
      total_not_positive:          false,
      total_differs_from_records:  false,
      excluded_on_not_built_node:  false,
      not_built_not_list:          false,
      invalid_not_built:           0,
      not_built_duplicate:         false,
      excluded_not_list:           false,
      unapproved_excluded:         0,
      excluded_duplicate:          false,
      cross_duplicate:             false,
      negative_counts:             false,
      ported_differs_from_passing: false,
      sum_mismatch:                false,
      counts_not_integers:         false,
    }
  }

  pub fn is_empty(self) -> bool {
    !self.triage_not_mapping
      && !self.cases_not_mapping
      && !self.triage_kind_not_not_built
      && !self.triage_reason_blank
      && !self.not_built_empty
      && !self.ported_not_zero
      && !self.passing_not_zero
      && !self.total_not_positive
      && !self.total_differs_from_records
      && !self.excluded_on_not_built_node
      && !self.not_built_not_list
      && self.invalid_not_built == 0
      && !self.not_built_duplicate
      && !self.excluded_not_list
      && self.unapproved_excluded == 0
      && !self.excluded_duplicate
      && !self.cross_duplicate
      && !self.negative_counts
      && !self.ported_differs_from_passing
      && !self.sum_mismatch
      && !self.counts_not_integers
  }

  /// `rollup.not_built_problems`.
  pub fn of(node: NodeFacts) -> RollupProblems {
    match node.status {
      | Status::Green => RollupProblems::of_mixed(node),
      | Status::NotBuilt => RollupProblems::of_not_built(node),
      | Status::DoNotPort | Status::Other => RollupProblems::clean(),
    }
  }

  /// `rollup.mixed_not_built_problems`: a green node that lists not_built cases.
  fn of_mixed(node: NodeFacts) -> RollupProblems {
    let p = RollupProblems::clean();
    let cases = match node.cases {
      | Some(cases) => cases,
      | None => return p,
    };
    let records = match cases.not_built {
      | RecordList::Missing => return p,
      | RecordList::NotList { .. } => return RollupProblems { not_built_not_list: true, ..p },
      | RecordList::List(t) => t,
    };
    RollupProblems {
      invalid_not_built: records.invalid,
      not_built_duplicate: records.duplicate_names,
      excluded_not_list: excluded_not_list(cases.excluded),
      unapproved_excluded: excluded_invalid(cases.excluded),
      excluded_duplicate: excluded_duplicate(cases.excluded),
      cross_duplicate: excluded_cross(cases),
      negative_counts: mixed_negative(cases),
      ported_differs_from_passing: mixed_ported_differs(cases),
      sum_mismatch: mixed_sum_mismatch(cases, records.len),
      counts_not_integers: integer_counts(cases).is_none(),
      ..p
    }
  }

  /// The full check of a node whose status is not_built.
  fn of_not_built(node: NodeFacts) -> RollupProblems {
    let mut p = RollupProblems::clean();
    let (kind_is_not_built, reason_is_text) = match node.triage {
      | Some(t) => (t.kind_is_not_built, t.reason_is_text),
      | None => {
        p.triage_not_mapping = true;
        (false, false)
      },
    };
    p.triage_kind_not_not_built = !kind_is_not_built;
    p.triage_reason_blank = !reason_is_text;
    let cases = match node.cases {
      | Some(cases) => cases,
      | None => {
        p.cases_not_mapping = true;
        CaseFacts::empty()
      },
    };
    let records = match cases.not_built {
      | RecordList::List(t) => {
        if t.len == 0 {
          p.not_built_empty = true;
          return p;
        }
        t
      },
      | _ => {
        p.not_built_empty = true;
        return p;
      },
    };
    p.ported_not_zero = !cases.ported.is_zero();
    p.passing_not_zero = !cases.passing.is_zero();
    match cases.total {
      | Count::Value(total) => {
        if total <= 0 {
          p.total_not_positive = true;
        } else {
          p.total_differs_from_records = (records.len as i64) != total;
        }
      },
      | _ => p.total_not_positive = true,
    }
    p.excluded_on_not_built_node = cases.excluded.is_truthy();
    p.invalid_not_built = records.invalid;
    p.not_built_duplicate = records.duplicate_names;
    p
  }
}

fn excluded_not_list(excluded: RecordList) -> bool {
  match excluded {
    | RecordList::NotList { .. } => true,
    | _ => false,
  }
}

fn excluded_invalid(excluded: RecordList) -> u32 {
  match excluded {
    | RecordList::List(e) => e.invalid,
    | _ => 0,
  }
}

fn excluded_duplicate(excluded: RecordList) -> bool {
  match excluded {
    | RecordList::List(e) => e.duplicate_names,
    | _ => false,
  }
}

/// `rollup.py` compares the names of the two lists only when excluded is a list.
fn excluded_cross(cases: CaseFacts) -> bool {
  match cases.excluded {
    | RecordList::List(_) => cases.cross_duplicate,
    | _ => false,
  }
}

/// `len(excluded)` when excluded is a list, else 0.
fn excluded_len(excluded: RecordList) -> u32 {
  match excluded {
    | RecordList::List(e) => e.len,
    | _ => 0,
  }
}

/// `(total, ported, passing)` when all three are integers.
fn integer_counts(cases: CaseFacts) -> Option<(i64, i64, i64)> {
  match (cases.total, cases.ported, cases.passing) {
    | (Count::Value(total), Count::Value(ported), Count::Value(passing)) => Some((total, ported, passing)),
    | _ => None,
  }
}

fn mixed_negative(cases: CaseFacts) -> bool {
  match integer_counts(cases) {
    | Some((total, ported, passing)) => total < 0 || ported < 0 || passing < 0,
    | None => false,
  }
}

fn mixed_ported_differs(cases: CaseFacts) -> bool {
  match integer_counts(cases) {
    | Some((_, ported, passing)) => ported != passing,
    | None => false,
  }
}

/// `total != passing + len(excluded) + len(not_built)`, summed in i128 where it cannot overflow.
fn mixed_sum_mismatch(cases: CaseFacts, records_len: u32) -> bool {
  match integer_counts(cases) {
    | Some((total, _, passing)) => {
      (total as i128) != (passing as i128) + (excluded_len(cases.excluded) as i128) + (records_len as i128)
    },
    | None => false,
  }
}

/// `rollup.is_done`.
pub fn is_done(node: NodeFacts) -> bool {
  node.status.counts_as_done()
    && RollupProblems::of(node).is_empty()
    && CountProblems::green_counts_clean(node)
    && node.ignored_green_tests() == 0
}
