// SPDX-License-Identifier: Apache-2.0
use crate::{
  aggregate, check_refusal, may_send, must_repair, observed as observed_write, posted, refusal_fatal, retains, unknown,
  Delivery, Digest, Groups, Refusal, Row, Status, Written,
};
use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};
#[derive(Default)]
pub struct Journal {
  pub acknowledged: Written,
  pub uncertain: Written,
  pub history: BTreeMap<String, Vec<String>>,
  delivery: BTreeMap<String, Delivery>,
  deferred: BTreeSet<String>,
  pub refusals: BTreeMap<String, Refusal>,
}
impl Journal {
  fn delivery(&self, h: &str) -> Delivery {
    self.delivery.get(h).copied().unwrap_or(Delivery::Idle)
  }

  pub fn refuse(&mut self, head: &str) {
    self.refusals.insert(head.into(), Refusal::Unverified);
    self.delivery.insert(head.into(), Delivery::Blocked);
  }

  pub fn verify_refusals(&mut self, before: &Groups, after: &Groups) {
    for (head, refusal) in &mut self.refusals {
      if *refusal != Refusal::Unverified {
        continue;
      }
      let all_observed = before.get(head).is_some_and(|rows| {
        !rows.is_empty() && rows.iter().all(|old| after.values().flatten().any(|new| new.number == old.number))
      });
      *refusal = check_refusal(after.contains_key(head), all_observed);
    }
  }

  pub fn has_fatal_refusal(&self) -> bool {
    self.refusals.values().copied().any(refusal_fatal)
  }

  pub fn record(&mut self, h: &str, s: Status, ok: bool, correcting: bool) {
    let next = posted(self.delivery(h), ok, correcting);
    self.delivery.insert(h.into(), next);
    let events = self.history.entry(h.into()).or_default();
    if ok {
      events.push(format!("published {}", s.0));
      self.acknowledged.insert(h.into(), s);
      self.uncertain.remove(h);
    } else if next == Delivery::Blocked {
      events.push(format!("correction unconfirmed ({}), stale success possible", s.0));
    } else {
      events.push(format!("{} response lost or rejected", s.0));
      self.uncertain.insert(h.into(), s);
    }
  }

  pub fn correction(&mut self, h: &str, rows: Option<&[Row]>, digest: Digest) -> Option<Status> {
    let sent = self.uncertain.get(h)?;
    let observed = rows.map(|r| aggregate(r, digest)).unwrap_or_else(unknown);
    if let Some(current) = rows {
      if !current.is_empty()
        && observed == *sent
        && current.iter().all(|r| r.previous.as_ref().is_some_and(|(s, d)| s == sent.0 && d == &sent.1))
      {
        self.history.entry(h.into()).or_default().push(format!("{} confirmed by reread", sent.0));
        self.acknowledged.insert(h.into(), sent.clone());
        self.uncertain.remove(h);
        self.delivery.insert(h.into(), observed_write(self.delivery(h)));
        return None;
      }
    }
    // No successful rewrite from incomplete or ambiguous evidence in this run. A failure is held
    // as `changes` holds it: only until a complete, clear review read lets the pending replace it.
    let cleared = rows.is_some_and(|current| !current.is_empty() && current.iter().all(|r| r.cleared));
    if matches!(observed.0, "success" | "pending") {
      let held = if sent.0 == "failure" {
        Some(sent.clone())
      } else if let Some(last) = self.acknowledged.get(h).filter(|s| s.0 == "failure") {
        Some(last.clone())
      } else if rows.is_some_and(|current| current.iter().any(Row::was_blocked)) {
        Some(Status("failure", "Prior blocker awaiting confirmation".into()))
      } else {
        None
      };
      if let Some(failure) = held.filter(|_| retains(true, cleared)) {
        return Some(failure);
      }
    }
    if observed.0 == "success" {
      Some(unknown())
    } else {
      Some(observed)
    }
  }

  pub fn needs_correction(&self, h: &str) -> bool {
    self.acknowledged.get(h).is_some_and(|v| v.0 == "success")
  }

  pub fn outstanding(&self) -> usize {
    let open = |h: &String| may_send(self.delivery(h));
    self.acknowledged.iter().filter(|(h, s)| s.0 == "success" && open(h) && !self.uncertain.contains_key(*h)).count()
      + self.uncertain.keys().filter(|h| open(h)).count()
  }

  pub fn can_send(&self, head: &str, correcting: bool) -> bool {
    may_send(self.delivery(head)) && (correcting || !self.deferred.contains(head))
  }

  pub fn deliveries(&self) -> impl Iterator<Item = (&String, Delivery)> {
    self.delivery.iter().map(|(h, d)| (h, *d))
  }

  pub fn needs_repair(&self) -> bool {
    !self.deferred.is_empty() || self.deliveries().any(|(_, d)| must_repair(d))
  }

  pub fn unsent(&mut self, head: &str, status: &Status, correcting: bool) {
    self.history.entry(head.into()).or_default().push(format!(
      "{} not sent (budget or launch failure){}",
      status.0,
      if correcting { ", correction unavailable, stale success possible" } else { "" }
    ));
    if correcting {
      self.delivery.insert(head.into(), posted(self.delivery(head), false, true));
    } else {
      self.deferred.insert(head.into());
    }
  }
}
