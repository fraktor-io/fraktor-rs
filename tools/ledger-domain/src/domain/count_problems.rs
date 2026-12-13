use crate::domain::{CaseFacts, Count, NodeFacts, Status};

/// The problems `ledger_node_check._check_counts` reports for one node that is
/// neither a completion candidate nor tied to a list of original cases, and the
/// green check of `ledger_node_check.check_node` on `#[ignore]` (#1609).
#[derive(Clone, Copy, Debug)]
pub struct CountProblems {
  pub total_not_integer:            bool,
  pub ported_not_integer:           bool,
  pub passing_not_integer:          bool,
  pub negative_counts:              bool,
  pub ported_required:              bool,
  pub ported_differs_from_equation: bool,
  pub ported_exceeds_total:         bool,
  pub passing_exceeds_ported:       bool,
  pub green_needs_integers:         bool,
  pub green_passing_differs:        bool,
  pub excluded_unapproved:          bool,
  pub not_built_unapproved:         bool,
  pub green_sum_mismatch:           bool,
  pub ported_below_carried:         bool,
  pub green_ignored_tests:          bool,
}

impl CountProblems {
  /// `rollup.count_problems` is empty (#1610): a green node meets the count
  /// rules `_check_counts` holds it to, without the ledger equation.
  pub fn green_counts_clean(node: NodeFacts) -> bool {
    match node.status {
      | Status::Green => {
        let cases = match node.cases {
          | Some(cases) => cases,
          | None => CaseFacts::empty(),
        };
        green_problems(cases, node.carried_cases).is_clean()
      },
      | _ => true,
    }
  }

  /// `_check_counts(node, cases, computed, None, ..., carried_count, candidate=False, unstarted)`.
  /// `computed` is the ported count the ledger equation gives, `None` when it
  /// cannot be computed.
  pub fn of(node: NodeFacts, computed: Option<i64>, unstarted: bool) -> CountProblems {
    let cases = match node.cases {
      | Some(cases) => cases,
      | None => CaseFacts::empty(),
    };
    let green = match node.status {
      | Status::Green => green_problems(cases, node.carried_cases),
      | _ => GreenProblems::clean(),
    };
    CountProblems {
      total_not_integer:            cases.total.is_non_null_non_integer(),
      ported_not_integer:           cases.ported.is_non_null_non_integer(),
      passing_not_integer:          cases.passing.is_non_null_non_integer(),
      negative_counts:              cases.total.is_negative()
        || cases.ported.is_negative()
        || cases.passing.is_negative(),
      ported_required:              ported_required(cases, computed, unstarted),
      ported_differs_from_equation: ported_differs_from_equation(cases.ported, computed),
      ported_exceeds_total:         exceeds(cases.ported, cases.total),
      passing_exceeds_ported:       exceeds(cases.passing, cases.ported),
      green_needs_integers:         green.needs_integers,
      green_passing_differs:        green.passing_differs,
      excluded_unapproved:          green.excluded_unapproved,
      not_built_unapproved:         green.not_built_unapproved,
      green_sum_mismatch:           green.sum_mismatch,
      ported_below_carried:         green.below_carried,
      green_ignored_tests:          !node.cases_malformed && node.ignored_green_tests() > 0,
    }
  }
}

/// The checks `_check_counts` adds for a green node.
#[derive(Clone, Copy, Debug)]
struct GreenProblems {
  needs_integers:       bool,
  passing_differs:      bool,
  excluded_unapproved:  bool,
  not_built_unapproved: bool,
  sum_mismatch:         bool,
  below_carried:        bool,
}

impl GreenProblems {
  fn is_clean(self) -> bool {
    !self.needs_integers
      && !self.passing_differs
      && !self.excluded_unapproved
      && !self.not_built_unapproved
      && !self.sum_mismatch
      && !self.below_carried
  }

  fn clean() -> GreenProblems {
    GreenProblems {
      needs_integers:       false,
      passing_differs:      false,
      excluded_unapproved:  false,
      not_built_unapproved: false,
      sum_mismatch:         false,
      below_carried:        false,
    }
  }
}

fn green_problems(cases: CaseFacts, carried_cases: u32) -> GreenProblems {
  match (cases.total, cases.ported, cases.passing) {
    | (Count::Value(total), Count::Value(ported), Count::Value(passing)) => {
      let excluded = cases.excluded.strictly_approved_count();
      let not_built = cases.not_built.strictly_approved_count();
      GreenProblems {
        needs_integers:       false,
        passing_differs:      passing != ported,
        excluded_unapproved:  excluded.is_none(),
        not_built_unapproved: not_built.is_none(),
        sum_mismatch:         sum_mismatch(total, ported, or_zero(excluded), or_zero(not_built)),
        below_carried:        ported < (carried_cases as i64),
      }
    },
    | _ => GreenProblems { needs_integers: true, ..GreenProblems::clean() },
  }
}

fn or_zero(count: Option<u32>) -> u32 {
  match count {
    | Some(n) => n,
    | None => 0,
  }
}

/// `total != ported + excluded + not_built`, without overflow.
fn sum_mismatch(total: i64, ported: i64, excluded: u32, not_built: u32) -> bool {
  (total as i128) != (ported as i128) + (excluded as i128) + (not_built as i128)
}

/// A missing `ported` is an error unless the node is unstarted or `total`
/// already equals the computed count.
fn ported_required(cases: CaseFacts, computed: Option<i64>, unstarted: bool) -> bool {
  match cases.ported {
    | Count::Missing => !(unstarted || total_equals(cases.total, computed)),
    | _ => false,
  }
}

fn total_equals(total: Count, computed: Option<i64>) -> bool {
  match (total, computed) {
    | (Count::Value(total), Some(c)) => total == c,
    | _ => false,
  }
}

fn ported_differs_from_equation(ported: Count, computed: Option<i64>) -> bool {
  match (ported, computed) {
    | (Count::Value(ported), Some(c)) => ported != c,
    | (Count::Value(_), None) => true,
    | _ => false,
  }
}

/// Both are integers and the first is larger.
fn exceeds(larger: Count, smaller: Count) -> bool {
  match (larger, smaller) {
    | (Count::Value(a), Count::Value(b)) => a > b,
    | _ => false,
  }
}
