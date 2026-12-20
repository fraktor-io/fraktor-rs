// SPDX-License-Identifier: Apache-2.0
use crate::{
  decide, retains, review_verdict, timeout_ms, unknown, Call, Input, Mergeability, ReviewTarget, Row, Status,
};
use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};
pub type Heads = BTreeMap<u64, String>;
pub fn relevant(action: &str, old: Option<&str>, new: Option<&str>) -> bool {
  if action == "edited" {
    return old.is_some() && old != new && (old == Some("main") || new == Some("main"));
  }
  new == Some("main")
}
pub fn confirmed(round: usize, multiple: bool, current: &Heads, previous: Option<&Heads>) -> bool {
  (round == 0 && !multiple && current.len() < 100) || previous == Some(current)
}
pub fn valid_oid(s: &str) -> bool {
  s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
#[derive(Default)]
pub struct Threads {
  ids: BTreeSet<String>,
  cursors: BTreeSet<String>,
  total: Option<u64>,
  open: usize,
}
pub fn parse_mergeability(merge: &str) -> Mergeability {
  match merge {
    | "MERGEABLE" => Mergeability::Mergeable,
    | "CONFLICTING" => Mergeability::Conflicting,
    | "UNKNOWN" => Mergeability::Unknown,
    | _ => Mergeability::Invalid,
  }
}

impl Threads {
  pub fn page(
    &mut self,
    total: u64,
    nodes: Vec<(String, bool)>,
    more: bool,
    cursor: Option<&str>,
  ) -> Result<(), Input> {
    if self.total.is_some_and(|n| n != total) {
      return Err(Input::Transient);
    }
    self.total = Some(total);
    if nodes.len() > 100 {
      return Err(Input::Fatal);
    }
    let empty = nodes.is_empty();
    for (id, resolved) in nodes {
      if id.is_empty() || !self.ids.insert(id) {
        return Err(Input::Fatal);
      }
      self.open += usize::from(!resolved);
    }
    let count = self.ids.len() as u64;
    if more {
      let token = cursor.ok_or(Input::Fatal)?;
      if empty || count >= total || token.is_empty() || !self.cursors.insert(token.into()) {
        return Err(Input::Fatal);
      }
    } else if count != total {
      return Err(Input::Fatal);
    }
    Ok(())
  }

  pub fn blocked(&self) -> bool {
    self.open > 0
  }

  pub fn verdict(&self, merge: &str) -> Status {
    self.verdict_for(ReviewTarget::PullRequest, merge)
  }

  pub fn verdict_for(&self, target: ReviewTarget, merge: &str) -> Status {
    let n = self.open;
    let suffix = if n == 1 { "" } else { "s" };
    let reviews = format!("{n} unresolved review thread{suffix}");
    let consistent = self.cursors.is_empty() && self.total == Some(self.ids.len() as u64);
    let mergeability = parse_mergeability(merge);
    let label = match (target, mergeability) {
      | (_, Mergeability::Conflicting) => "Merge conflict",
      | (ReviewTarget::PullRequest, Mergeability::Unknown) => {
        if n == 0 {
          "Mergeability pending (recalculating)"
        } else {
          "Mergeability pending"
        }
      },
      | (ReviewTarget::MergeGroup, Mergeability::Unknown) => "Merge queue head built",
      | (_, Mergeability::Mergeable) => "No conflict",
      | (_, Mergeability::Invalid) => "Mergeability unknown",
    };
    let verdict = review_verdict(target, mergeability, n > 0, !consistent);
    let description = if !consistent && n == 0 && mergeability != Mergeability::Conflicting {
      "Cross-page consistency unknown, unresolved count unavailable".into()
    } else {
      format!("{label}, {reviews}")
    };
    Status(verdict.state(), description)
  }
}
pub type Groups = BTreeMap<String, Vec<Row>>;
pub type Written = BTreeMap<String, Status>;
pub type Digest = fn(&str) -> String;
pub fn aggregate(rows: &[Row], digest: Digest) -> Status {
  let Some(first) = rows.first() else { return unknown() };
  if rows.iter().any(|r| r.base != first.base) && rows.iter().all(|r| r.status.0 == "success") {
    return unknown();
  }
  let mut sorted = rows.iter().map(|r| (r.status.0, r.number, &r.status.1)).collect::<Vec<_>>();
  sorted.sort_by_key(|(s, n, _)| {
    (
      match *s {
        | "error" => 0,
        | "failure" => 1,
        | "pending" => 2,
        | _ => 3,
      },
      *n,
    )
  });
  let details = sorted.iter().map(|(_, n, d)| format!("#{n} {d}")).collect::<Vec<_>>().join(" | ");
  let (state, n, d) = sorted[0];
  Status(state, if details.len() <= 140 { details } else { long_description(&sorted, n, d, digest) })
}
pub fn changes(groups: &Groups, written: &Written, digest: Digest) -> Written {
  groups
    .iter()
    .filter_map(|(head, rows)| {
      let result = aggregate(rows, digest);
      let blocked = written.get(head).is_some_and(|last| last.0 == "failure") || rows.iter().any(Row::was_blocked);
      if result.0 == "pending" && retains(blocked, rows.iter().all(|r| r.cleared)) {
        return None;
      }
      let changed = match written.get(head) {
        | Some(last) => last != &result,
        | None => rows.iter().any(|r| r.previous.as_ref().is_none_or(|(s, d)| s != result.0 || d != &result.1)),
      };
      changed.then(|| (head.clone(), result))
    })
    .collect()
}
pub fn compensate(written: &Written) -> Written {
  written.iter().filter(|(_, s)| s.0 == "success").map(|(h, _)| (h.clone(), unknown())).collect()
}

pub const GRAPH_BATCH: usize = 20;
pub const LIST_ATTEMPTS: usize = 3;
pub const WRITE_LIMIT: usize = 4;
pub fn next_status(attempt: usize, result: Status) -> Status {
  if result.0 == "success" && attempt + 1 >= WRITE_LIMIT {
    Status(decide(Input::Clear, false, true).state(), "Readiness pending, evidence changed during publication".into())
  } else {
    result
  }
}
// Keep legacy digest ranks. The encoded state distinguishes pending from success.
fn long_description(rows: &[(&str, u64, &String)], n: u64, d: &str, hash: Digest) -> String {
  let entries = rows
    .iter()
    .map(|(state, number, message)| {
      let rank = match *state {
        | "error" => 0,
        | "failure" => 1,
        | _ => 2,
      };
      format!("[{rank}, {number}, [\"{state}\", \"{message}\"]]")
    })
    .collect::<Vec<_>>()
    .join(", ");
  let digest = hash(&format!("[{entries}]"));
  format!("#{n} {d} ({} PRs, {})", rows.len(), &digest[..12])
}

pub fn incomplete_review(merge: &str) -> Status {
  Status(
    "error",
    if merge == "CONFLICTING" {
      "Merge conflict, unresolved count unknown".into()
    } else {
      "unresolved count unknown".into()
    },
  )
}
pub fn quota_allows(calls: usize, elapsed: u64, correction: bool) -> bool {
  if correction {
    calls < 200 && elapsed < 480
  } else {
    calls < 160 && elapsed < 400
  }
}

/// A write has a three second timeout and one second for local overhead. Reserved corrections and
/// the reread estimate are counted in write slots.
pub const SLOT_MS: u64 = 4000;
/// Local overhead around one attempt: process start, output parsing and the poll interval.
const OVERHEAD_MS: u64 = 1000;
/// Worst-case wall time of one attempt, from its admission to its end: the wait before it, its
/// timeout and the local overhead.
pub fn slot_ms(call: Call, wait_ms: u64) -> u64 {
  wait_ms.saturating_add(timeout_ms(call)).saturating_add(OVERHEAD_MS)
}
/// Admits one attempt that may take `slot` ms. Once admitted, the attempt, the reread after an
/// ordinary write and `reserve` corrections still end before the deadline. A reread attempt is
/// admitted against its own slot, so a slow reread is refused before it can use the reserve.
pub fn admits(calls: usize, elapsed_ms: u64, slot: u64, reserve: usize, reread: usize, correction: bool) -> bool {
  let ordinary = 1usize.saturating_add(reread);
  let total = ordinary.saturating_add(reserve);
  let fits = |n: usize, max: usize, deadline: u64| {
    let rest = ((n - 1) as u64).saturating_mul(SLOT_MS);
    calls.saturating_add(n) <= max && elapsed_ms.saturating_add(slot).saturating_add(rest) <= deadline
  };
  quota_allows(calls, elapsed_ms / 1000, correction)
    && fits(total, 200, 480000)
    && (correction || fits(ordinary, 160, 400000))
}
