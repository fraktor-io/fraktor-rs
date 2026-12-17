// SPDX-License-Identifier: Apache-2.0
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
impl Threads {
  pub fn page(&mut self, total: u64, nodes: Vec<(String, bool)>, more: bool, cursor: Option<&str>) -> Option<()> {
    if self.total.replace(total).is_some_and(|n| n != total) || nodes.len() > 100 {
      return None;
    }
    let empty = nodes.is_empty();
    for (id, resolved) in nodes {
      if id.is_empty() || !self.ids.insert(id) {
        return None;
      }
      self.open += usize::from(!resolved);
    }
    let count = self.ids.len() as u64;
    if more {
      let token = cursor?;
      if empty || count >= total || token.is_empty() || !self.cursors.insert(token.into()) {
        return None;
      }
    } else if count != total {
      return None;
    }
    Some(())
  }

  pub fn verdict(&self, merge: &str) -> Status {
    let n = self.open;
    let suffix = if n == 1 { "" } else { "s" };
    let reviews = format!("{n} unresolved review thread{suffix}");
    let consistent = self.cursors.is_empty() && self.total == Some(self.ids.len() as u64);
    match merge {
      | "CONFLICTING" => Status("failure", format!("Merge conflict, {reviews}")),
      | "MERGEABLE" if n > 0 => Status("failure", format!("No conflict, {reviews}")),
      | "UNKNOWN" if n > 0 => Status("failure", format!("Mergeability pending, {reviews}")),
      // Repeated all-clear traversals can hide alternating blockers on different pages.
      | "MERGEABLE" if consistent => Status("success", format!("No conflict, {reviews}")),
      | "UNKNOWN" if consistent => Status("pending", format!("Mergeability pending (recalculating), {reviews}")),
      | "MERGEABLE" | "UNKNOWN" => {
        Status("error", "Cross-page consistency unknown, unresolved count unavailable".into())
      },
      | _ => Status("error", format!("Mergeability unknown, {reviews}")),
    }
  }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Status(pub &'static str, pub String);
pub fn unknown() -> Status {
  Status("error", "Readiness unknown, unresolved count unavailable".into())
}
pub struct Row {
  pub number: u64,
  pub base: String,
  pub status: Status,
  pub previous: Option<(String, String)>,
}
pub type Groups = BTreeMap<String, Vec<Row>>;
pub type Written = BTreeMap<String, Status>;
pub fn aggregate(rows: &[Row]) -> Status {
  let Some(first) = rows.first() else { return unknown() };
  if rows.iter().any(|r| r.base != first.base) {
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
  Status(state, if details.len() <= 140 { details } else { long_description(&sorted, n, d) })
}
pub fn changes(groups: &Groups, written: &Written) -> Written {
  groups
    .iter()
    .filter_map(|(head, rows)| {
      let result = aggregate(rows);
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

pub const LIST_ATTEMPTS: usize = 3;
pub const WRITE_LIMIT: usize = 4;
pub fn next_status(attempt: usize, result: Status) -> Status {
  if attempt + 1 >= WRITE_LIMIT {
    unknown()
  } else {
    result
  }
}
pub struct Evidence<'a> {
  pub number: u64,
  pub state: &'a str,
  pub target: &'a str,
  pub head: &'a str,
  pub commit: &'a str,
  pub merge: &'a str,
  pub base: &'a str,
  pub main: &'a str,
}
impl Evidence<'_> {
  pub fn matches(&self, n: u64, head: &str, merge: &str, base: &str) -> bool {
    self.number == n
      && self.state == "OPEN"
      && self.target == "main"
      && self.head == head
      && self.commit == head
      && self.merge == merge
      && self.base == base
      && self.main == base
      && valid_oid(base)
  }
}

// Keep legacy digest ranks. The encoded state distinguishes pending from success.
fn long_description(rows: &[(&str, u64, &String)], n: u64, d: &str) -> String {
  use sha2::{Digest, Sha256};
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
  let digest = format!("{:x}", Sha256::digest(format!("[{entries}]").as_bytes()));
  format!("#{n} {d} ({} PRs, {})", rows.len(), &digest[..12])
}

#[derive(Default)]
pub struct Journal {
  pub acknowledged: Written,
  pub uncertain: Written,
  pub history: BTreeMap<String, Vec<String>>,
  pub failed: bool,
  pub blocked: BTreeSet<String>,
  deferred: BTreeSet<String>,
}
impl Journal {
  pub fn record(&mut self, h: &str, s: Status, ok: bool, correcting: bool) {
    let events = self.history.entry(h.into()).or_default();
    if ok {
      events.push(format!("published {}", s.0));
      self.acknowledged.insert(h.into(), s);
      self.uncertain.remove(h);
    } else {
      self.failed = true;
      if correcting {
        events.push(format!("correction unconfirmed ({}), stale success possible", s.0));
        self.blocked.insert(h.into());
      } else {
        events.push(format!("{} response lost or rejected", s.0));
        self.uncertain.insert(h.into(), s);
      }
    }
  }

  pub fn correction(&mut self, h: &str, rows: Option<&[Row]>) -> Option<Status> {
    let sent = self.uncertain.get(h)?;
    let observed = rows.map(aggregate).unwrap_or_else(unknown);
    if let Some(rows) = rows {
      if !rows.is_empty()
        && observed == *sent
        && rows.iter().all(|r| r.previous.as_ref().is_some_and(|(s, d)| s == sent.0 && d == &sent.1))
      {
        self.history.entry(h.into()).or_default().push(format!("{} confirmed by reread", sent.0));
        self.acknowledged.insert(h.into(), sent.clone());
        self.uncertain.remove(h);
        return None;
      }
    }
    // No successful rewrite from incomplete or ambiguous evidence in this run.
    if observed.0 == "success" {
      Some(unknown())
    } else {
      Some(observed)
    }
  }

  pub fn needs_correction(&self, h: &str) -> bool {
    self.acknowledged.get(h).is_some_and(|v| v.0 == "success")
  }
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

/// One external call has a three second timeout and one second for local overhead.
pub const SLOT_MS: u64 = 4000;
pub const REQUEST_MS: u64 = 3000;
pub fn admits(calls: usize, elapsed_ms: u64, reserve: usize, reread: usize, correction: bool) -> bool {
  let ordinary = 1usize.saturating_add(reread);
  let total = ordinary.saturating_add(reserve);
  let fits = |n: usize, max: usize, deadline: u64| {
    calls.saturating_add(n) <= max && elapsed_ms.saturating_add((n as u64).saturating_mul(SLOT_MS)) <= deadline
  };
  quota_allows(calls, elapsed_ms / 1000, correction)
    && fits(total, 200, 480000)
    && (correction || fits(ordinary, 160, 400000))
}
impl Journal {
  pub fn outstanding(&self) -> usize {
    self
      .acknowledged
      .iter()
      .filter(|(h, s)| s.0 == "success" && !self.blocked.contains(*h) && !self.uncertain.contains_key(*h))
      .count()
      + self.uncertain.keys().filter(|h| !self.blocked.contains(*h)).count()
  }

  pub fn can_send(&self, head: &str, correcting: bool) -> bool {
    !self.blocked.contains(head) && (correcting || !self.deferred.contains(head))
  }

  pub fn unsent(&mut self, head: &str, status: &Status, correcting: bool) {
    self.failed = true;
    self.history.entry(head.into()).or_default().push(format!(
      "{} not sent (budget or launch failure){}",
      status.0,
      if correcting { ", correction unavailable, stale success possible" } else { "" }
    ));
    if correcting {
      self.blocked.insert(head.into());
    } else {
      self.deferred.insert(head.into());
    }
  }
}
