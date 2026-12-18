// SPDX-License-Identifier: Apache-2.0
//! Strict ratchet of the cyclomatic and cognitive complexity of one production function.
#![no_std]

/// Highest cyclomatic complexity a function may have without a lock row.
pub const CYCLOMATIC_LIMIT: u32 = 15;
/// Highest cognitive complexity a function may have without a lock row.
pub const COGNITIVE_LIMIT: u32 = 15;

/// The two scores the ratchet judges, each against its own limit and its own row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
  Cyclomatic,
  Cognitive,
}

/// The default limit of a metric.
pub fn limit(metric: Metric) -> u32 {
  match metric {
    | Metric::Cyclomatic => CYCLOMATIC_LIMIT,
    | Metric::Cognitive => COGNITIVE_LIMIT,
  }
}

/// Everything the ratchet needs to know about one metric of one function.
///
/// `base_cap` is the row in the lock the checker was built with, `cand_cap` the
/// row in the lock of the scanned checkout. A function that no longer exists scores 0.
/// `shared` says whether the scanned file has more than one production definition with
/// the function's name; `score` is then the highest of their scores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FuncFacts {
  pub score: u32,
  pub limit: u32,
  pub base_cap: Option<u32>,
  pub cand_cap: Option<u32>,
  pub shared: bool,
}

/// The one judgement of a metric. Every variant except `Clean` is a violation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Clean,
  Overflow,
  Stale,
  Tighten,
  Growth,
  NewRow,
  RaisedRow,
  SharedRow,
}

/// Rows can only shrink against the base, a row must track the exact score, and a
/// locked name over its limit has exactly one definition.
pub fn judge(facts: FuncFacts) -> Verdict {
  match facts.cand_cap {
    | None => {
      if facts.score > facts.limit {
        Verdict::Overflow
      } else {
        Verdict::Clean
      }
    },
    | Some(cap) => match facts.base_cap {
      | None => Verdict::NewRow,
      | Some(base) => {
        if cap > base {
          Verdict::RaisedRow
        } else if facts.score <= facts.limit {
          Verdict::Stale
        } else if facts.shared {
          Verdict::SharedRow
        } else if facts.score > cap {
          Verdict::Growth
        } else if facts.score < cap {
          Verdict::Tighten
        } else {
          Verdict::Clean
        }
      },
    },
  }
}

/// How the measurement version of the scanned lock compares with the version of the checker's own lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Measurement {
  Same,
  Raised,
  Lowered,
}

/// `base` is the version of the lock the checker was built with, `cand` the version of the scanned lock.
pub fn measurement(base: u32, cand: u32) -> Measurement {
  if cand > base {
    Measurement::Raised
  } else if cand < base {
    Measurement::Lowered
  } else {
    Measurement::Same
  }
}

/// The judgement of a checker whose measurement is older than the scanned lock's. It cannot compute
/// the new scores, so it measures with its own code against its own row: an unlocked score over the
/// limit, a shared locked name, and growth above the base row still fail. A loose or stale base row
/// passes, because the scanned lock was rewritten under the newer measurement.
pub fn judge_raised(facts: FuncFacts) -> Verdict {
  match facts.base_cap {
    | None => {
      if facts.score > facts.limit {
        Verdict::Overflow
      } else {
        Verdict::Clean
      }
    },
    | Some(base) => {
      if facts.score <= facts.limit {
        Verdict::Clean
      } else if facts.shared {
        Verdict::SharedRow
      } else if facts.score > base {
        Verdict::Growth
      } else {
        Verdict::Clean
      }
    },
  }
}
