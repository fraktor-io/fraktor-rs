// SPDX-License-Identifier: Apache-2.0
//! Pure ledger completion decision model mirroring `tools/ledger-domain` and `rollup.py`.

#[derive(Clone, Copy, Debug)]
pub enum Status {
  Green,
  NotBuilt,
  DoNotPort,
  Other,
}

impl Status {
  pub fn counts_as_done(self) -> bool {
    matches!(self, Status::Green | Status::NotBuilt | Status::DoNotPort)
  }
}

#[derive(Clone, Copy, Debug)]
pub enum Count {
  Missing,
  NotInteger,
  Value(i64),
}

impl Count {
  pub fn is_zero(self) -> bool {
    matches!(self, Count::Value(0))
  }
}

#[derive(Clone, Copy, Debug)]
pub struct RecordTally {
  pub len:             u32,
  pub invalid:         u32,
  pub duplicate_names: bool,
}

impl RecordTally {
  pub fn strictly_approved(self) -> bool {
    self.invalid == 0 && !self.duplicate_names
  }
}

#[derive(Clone, Copy, Debug)]
pub enum RecordList {
  Missing,
  NotList { truthy: bool },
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

  pub fn strictly_approved_count(self) -> Option<u32> {
    match self {
      | RecordList::Missing => Some(0),
      | RecordList::NotList { .. } => None,
      | RecordList::List(t) => t.strictly_approved().then_some(t.len),
    }
  }
}

#[derive(Clone, Copy, Debug)]
pub struct TriageFacts {
  pub kind_is_not_built: bool,
  pub reason_is_text:    bool,
}

#[derive(Clone, Copy, Debug)]
pub struct CaseFacts {
  pub total:           Count,
  pub ported:          Count,
  pub passing:         Count,
  pub excluded:        RecordList,
  pub not_built:       RecordList,
  pub cross_duplicate: bool,
}

impl CaseFacts {
  pub fn empty() -> Self {
    Self {
      total:           Count::Missing,
      ported:          Count::Missing,
      passing:         Count::Missing,
      excluded:        RecordList::Missing,
      not_built:       RecordList::Missing,
      cross_duplicate: false,
    }
  }
}

#[derive(Clone, Copy, Debug)]
pub struct NodeFacts {
  pub status:          Status,
  pub triage:          Option<TriageFacts>,
  pub cases:           Option<CaseFacts>,
  pub carried_cases:   u32,
  pub ignored_counted: u32,
}

impl NodeFacts {
  pub fn ignored_green_tests(self) -> u32 {
    match self.status {
      | Status::Green => self.ignored_counted,
      | _ => 0,
    }
  }
}

#[derive(Clone, Copy, Debug, Default)]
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

  pub fn of(node: NodeFacts) -> Self {
    match node.status {
      | Status::Green => Self::of_mixed(node),
      | Status::NotBuilt => Self::of_not_built(node),
      | Status::DoNotPort | Status::Other => Self::default(),
    }
  }

  fn of_mixed(node: NodeFacts) -> Self {
    let clean = Self::default();
    let Some(cases) = node.cases else { return clean };
    let records = match cases.not_built {
      | RecordList::Missing => return clean,
      | RecordList::NotList { .. } => return Self { not_built_not_list: true, ..clean },
      | RecordList::List(t) => t,
    };
    let ints = match (cases.total, cases.ported, cases.passing) {
      | (Count::Value(t), Count::Value(p), Count::Value(pass)) => Some((t, p, pass)),
      | _ => None,
    };
    let (ex_not_list, ex_invalid, ex_dup, ex_len, cross) = match cases.excluded {
      | RecordList::NotList { .. } => (true, 0, false, 0, false),
      | RecordList::List(e) => (false, e.invalid, e.duplicate_names, e.len, cases.cross_duplicate),
      | RecordList::Missing => (false, 0, false, 0, false),
    };
    Self {
      invalid_not_built: records.invalid,
      not_built_duplicate: records.duplicate_names,
      excluded_not_list: ex_not_list,
      unapproved_excluded: ex_invalid,
      excluded_duplicate: ex_dup,
      cross_duplicate: cross,
      negative_counts: ints.is_some_and(|(t, p, pass)| t < 0 || p < 0 || pass < 0),
      ported_differs_from_passing: ints.is_some_and(|(_, p, pass)| p != pass),
      sum_mismatch: ints
        .is_some_and(|(t, _, pass)| (t as i128) != (pass as i128) + (ex_len as i128) + (records.len as i128)),
      counts_not_integers: ints.is_none(),
      ..clean
    }
  }

  fn of_not_built(node: NodeFacts) -> Self {
    let mut p = Self::default();
    let (kind_ok, reason_ok) = match node.triage {
      | Some(t) => (t.kind_is_not_built, t.reason_is_text),
      | None => {
        p.triage_not_mapping = true;
        (false, false)
      },
    };
    p.triage_kind_not_not_built = !kind_ok;
    p.triage_reason_blank = !reason_ok;
    let cases = match node.cases {
      | Some(c) => c,
      | None => {
        p.cases_not_mapping = true;
        CaseFacts::empty()
      },
    };
    let records = match cases.not_built {
      | RecordList::List(t) if t.len > 0 => t,
      | _ => {
        p.not_built_empty = true;
        return p;
      },
    };
    p.ported_not_zero = !cases.ported.is_zero();
    p.passing_not_zero = !cases.passing.is_zero();
    match cases.total {
      | Count::Value(total) if total > 0 => p.total_differs_from_records = (records.len as i64) != total,
      | _ => p.total_not_positive = true,
    }
    p.excluded_on_not_built_node = cases.excluded.is_truthy();
    p.invalid_not_built = records.invalid;
    p.not_built_duplicate = records.duplicate_names;
    p
  }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct GreenCountProblems {
  pub needs_integers:       bool,
  pub passing_differs:      bool,
  pub excluded_unapproved:  bool,
  pub not_built_unapproved: bool,
  pub sum_mismatch:         bool,
  pub below_carried:        bool,
}

impl GreenCountProblems {
  pub fn is_clean(self) -> bool {
    !self.needs_integers
      && !self.passing_differs
      && !self.excluded_unapproved
      && !self.not_built_unapproved
      && !self.sum_mismatch
      && !self.below_carried
  }

  pub fn of(node: NodeFacts) -> Self {
    if !matches!(node.status, Status::Green) {
      return Self::default();
    }
    let cases = node.cases.unwrap_or_else(CaseFacts::empty);
    match (cases.total, cases.ported, cases.passing) {
      | (Count::Value(total), Count::Value(ported), Count::Value(passing)) => {
        let excluded = cases.excluded.strictly_approved_count();
        let not_built = cases.not_built.strictly_approved_count();
        let sum = (ported as i128) + (excluded.unwrap_or(0) as i128) + (not_built.unwrap_or(0) as i128);
        Self {
          needs_integers:       false,
          passing_differs:      passing != ported,
          excluded_unapproved:  excluded.is_none(),
          not_built_unapproved: not_built.is_none(),
          sum_mismatch:         (total as i128) != sum,
          below_carried:        ported < (node.carried_cases as i64),
        }
      },
      | _ => Self { needs_integers: true, ..Self::default() },
    }
  }
}

#[derive(Clone, Copy, Debug)]
pub struct GoalTally {
  pub members: u32,
  pub pending: u32,
}

impl GoalTally {
  pub fn start() -> Self {
    Self { members: 0, pending: 0 }
  }

  pub fn add(self, done: bool, lineage_ok: bool) -> Self {
    let pending = if done && lineage_ok { self.pending } else { self.pending.saturating_add(1) };
    Self { members: self.members.saturating_add(1), pending }
  }

  pub fn is_complete(self) -> bool {
    self.members > 0 && self.pending == 0
  }
}

pub fn is_done(node: NodeFacts) -> bool {
  node.status.counts_as_done()
    && RollupProblems::of(node).is_empty()
    && GreenCountProblems::of(node).is_clean()
    && node.ignored_green_tests() == 0
}
