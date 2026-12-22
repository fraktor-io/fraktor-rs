// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the real-time timer of an ask's deadline.

use crate::delivery_pool_decision::DeliveryPoolDecision;
use crate::tests::dilated;
use core::cmp::{Ordering as CmpOrdering, Reverse};
use core::iter;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::sync::{
  atomic::{AtomicU8, AtomicUsize, Ordering},
  mpsc, Arc, Mutex,
};

use fraktor_actor_port::{DeadlineJob, DeadlineTimer};
use serde::Deserialize;

use super::{lock, run_isolated, schedule_cancellable, DeliveryPool, Entry, CANCELLED, PENDING, RAN};
use crate::StdExecutionHost;

use std::env;
use std::panic;
use std::process::Command;
use std::thread;
use std::time::Instant;
#[test]
fn a_cancel_before_the_deadline_stops_the_job() {
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&runs);
  let cancel = schedule_cancellable(
    Duration::from_millis(50),
    Box::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      None
    }),
  );

  assert!(cancel.cancel(), "the job had not run");
  thread::sleep(dilated(Duration::from_millis(150)));
  assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[test]
fn a_job_that_ran_cannot_be_cancelled_afterwards() {
  let (ran, done) = mpsc::channel();
  let cancel = schedule_cancellable(
    Duration::ZERO,
    Box::new(move || {
      ran.send(()).expect("the test waits for the job");
      None
    }),
  );

  done.recv_timeout(dilated(Duration::from_secs(2))).expect("the job ran");
  assert!(!cancel.cancel(), "a cancel after the job ran does not report success");
}

#[test]
fn a_delivery_runs_off_the_timer_thread_and_a_blocked_one_does_not_delay_the_next_deadline() {
  let (seen, threads) = mpsc::channel::<(&'static str, Option<String>)>();
  let (release, blocked) = mpsc::channel::<()>();
  let blocking = seen.clone();
  let _first = StdExecutionHost.schedule_after(
    Duration::ZERO,
    Box::new(move || {
      blocking.send(("decide", thread::current().name().map(String::from))).expect("the test listens");
      Some(Box::new(move || {
        blocking.send(("deliver", thread::current().name().map(String::from))).expect("the test listens");
        let _released = blocked.recv_timeout(dilated(Duration::from_secs(5)));
      }) as DeadlineJob)
    }),
  );
  let (decide, timer_thread) = threads.recv_timeout(dilated(Duration::from_secs(2))).expect("the decision ran");
  let (deliver, delivery_thread) = threads.recv_timeout(dilated(Duration::from_secs(2))).expect("the delivery ran");
  assert_eq!((decide, deliver), ("decide", "deliver"));
  assert_ne!(timer_thread, delivery_thread, "the delivery runs outside the timer's context");

  let second = seen;
  let _next = StdExecutionHost.schedule_after(
    Duration::from_millis(10),
    Box::new(move || {
      second.send(("next", None)).expect("the test listens");
      None
    }),
  );
  let (next, _) =
    threads.recv_timeout(dilated(Duration::from_secs(2))).expect("the next deadline came while a delivery blocks");
  assert_eq!(next, "next");
  release.send(()).expect("the blocked delivery waits");
}

#[test]
fn deliveries_beyond_initial_threads_do_not_starve_another_deadline_delivery() {
  const BLOCKED_DELIVERIES: usize = 3;
  let (entered_tx, entered_rx) = mpsc::channel::<usize>();
  let mut releases = Vec::with_capacity(BLOCKED_DELIVERIES);
  let mut _cancels = Vec::with_capacity(BLOCKED_DELIVERIES + 1);

  for index in 0..BLOCKED_DELIVERIES {
    let entered = entered_tx.clone();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    releases.push(release_tx);
    _cancels.push(StdExecutionHost.schedule_after(
      Duration::ZERO,
      Box::new(move || {
        Some(Box::new(move || {
          let _sent = entered.send(index);
          let _released = release_rx.recv_timeout(dilated(Duration::from_secs(5)));
        }) as DeadlineJob)
      }),
    ));
  }

  for _ in 0..BLOCKED_DELIVERIES {
    entered_rx
      .recv_timeout(dilated(Duration::from_secs(2)))
      .expect("each blocked delivery should start without waiting for earlier blocked deliveries");
  }

  let (delivered_tx, delivered_rx) = mpsc::channel::<()>();
  _cancels.push(StdExecutionHost.schedule_after(
    Duration::from_millis(10),
    Box::new(move || {
      Some(Box::new(move || {
        let _sent = delivered_tx.send(());
      }) as DeadlineJob)
    }),
  ));

  let arrived = delivered_rx.recv_timeout(dilated(Duration::from_secs(1)));
  for release in releases {
    let _sent = release.send(());
  }
  arrived.expect("another deadline delivery should not be starved by blocked deliveries");
}

fn block_core_workers(pool: &Arc<DeliveryPool>, count: usize) -> Vec<mpsc::Sender<()>> {
  let (entered_tx, entered_rx) = mpsc::channel::<()>();
  let mut releases = Vec::with_capacity(count);
  for _ in 0..count {
    let entered = entered_tx.clone();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    releases.push(release_tx);
    pool.submit(Box::new(move || {
      let _sent = entered.send(());
      let _released = release_rx.recv_timeout(dilated(Duration::from_secs(5)));
    }));
  }
  for _ in 0..count {
    entered_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("core blocked jobs should start");
  }
  releases
}

#[test]
fn delivery_pool_reuses_idle_workers_without_spawning_extra_threads() {
  let pool = DeliveryPool::new(2, Duration::from_secs(30));
  let releases = block_core_workers(&pool, 2);

  let (done_tx, done_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = done_tx.send(());
  }));
  done_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("third job should run on an on-demand worker");
  assert_eq!(lock(&pool.state).total_workers, 3);

  let wait_idle_deadline = Instant::now() + dilated(Duration::from_secs(1));
  while lock(&pool.state).idle_workers < 1 && Instant::now() < wait_idle_deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  let (reused_tx, reused_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = reused_tx.send(());
  }));
  reused_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("fourth job should reuse the idle worker");
  assert_eq!(lock(&pool.state).total_workers, 3, "reusing an idle worker should not spawn a fourth thread");

  for release in releases {
    let _sent = release.send(());
  }
}

#[test]
fn delivery_pool_retires_excess_idle_workers_after_keep_alive() {
  let pool = DeliveryPool::new(2, Duration::from_millis(50));
  let releases = block_core_workers(&pool, 2);

  let (done_tx, done_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = done_tx.send(());
  }));
  done_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("third job should run on an on-demand worker");

  let retire_deadline = Instant::now() + dilated(Duration::from_secs(2));
  while lock(&pool.state).total_workers > 2 && Instant::now() < retire_deadline {
    thread::sleep(dilated(Duration::from_millis(10)));
  }
  assert_eq!(lock(&pool.state).total_workers, 2, "excess idle worker should exit after keep-alive");

  for release in releases {
    let _sent = release.send(());
  }
}

const SPAWN_FAILURE_CHILD_ENV: &str = "FRAKTOR_DEADLINE_SPAWN_FAILURE_CHILD";

struct DropPanics;

impl Drop for DropPanics {
  fn drop(&mut self) {
    panic!("panic while dropping panic payload");
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct SpawnFailObserved {
  phases: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct SpawnFailRow {
  action: String,
  s: SpawnFailObserved,
}

fn replay_spawn_failure_trace(pool: &Arc<DeliveryPool>, rows: &[SpawnFailRow]) -> Result<(), (usize, String)> {
  let decided = Arc::new(Mutex::new(BTreeSet::<u32>::new()));
  let delivered = Arc::new(Mutex::new(BTreeSet::<u32>::new()));
  let mut next = 0_u32;

  for (step, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | action if action.starts_with("initWith(") => {},
      | "scheduleDue(SpawnFailDelivery)" => {
        next += 1;
        let id = next;
        lock(&decided).insert(id);
        let delivered_log = Arc::clone(&delivered);
        pool.submit(Box::new(move || {
          lock(&delivered_log).insert(id);
        }));
      },
      | other => panic!("unexpected action in spawn-failure trace: {other}"),
    }

    let decided_set = lock(&decided);
    let delivered_set = lock(&delivered);
    let actual = SpawnFailObserved {
      phases: (1..=4_u32)
        .map(|id| {
          if delivered_set.contains(&id) {
            String::from("Delivered")
          } else if decided_set.contains(&id) {
            String::from("AwaitingDelivery")
          } else {
            String::from("NotRun")
          }
        })
        .collect(),
    };
    if actual != row.s {
      return Err((step, row.action.clone()));
    }
  }
  Ok(())
}

fn assert_spawn_failure_child() {
  let pool = DeliveryPool::new(2, Duration::from_secs(30));
  assert!(pool.spawn_worker().is_err(), "child process with oversized RUST_MIN_STACK must fail OS thread creation");

  let (done_tx, done_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = done_tx.send(());
  }));
  done_rx
    .recv_timeout(dilated(Duration::from_millis(500)))
    .expect("queued job must run even when worker spawn fails with no live workers");

  let (after_panic_tx, after_panic_rx) = mpsc::channel::<()>();
  {
    let mut state = lock(&pool.state);
    state.queue.push_back(Box::new(|| panic!("panicking delivery during inline fallback")));
    state.queue.push_back(Box::new(|| panic::panic_any(DropPanics)));
  }
  pool.submit(Box::new(move || {
    let _sent = after_panic_tx.send(());
  }));
  after_panic_rx
    .recv_timeout(dilated(Duration::from_millis(500)))
    .expect("panicking inline fallback job must not block draining remaining queued jobs");

  let state = lock(&pool.state);
  assert!(state.queue.is_empty(), "queue must be empty after spawn-failure recovery");
  assert_eq!(state.total_workers, 0, "failed spawn must not leak worker count");
  drop(state);

  let traces: BTreeMap<String, Vec<SpawnFailRow>> =
    serde_json::from_str(include_str!("../tests/std_deadline_timer_traces.json"))
      .expect("std_deadline_timer fixture decodes");
  let positive = traces.get("spawnFailureStillDeliversTest").expect("positive spawn-failure trace exists");
  replay_spawn_failure_trace(&pool, positive).expect("positive spawn-failure trace must match DeliveryPool");

  let negative = traces.get("spawnFailStallsViolatesInvariantTest").expect("negative spawn-failure trace exists");
  let (_, diverged_action) = replay_spawn_failure_trace(&pool, negative)
    .expect_err("broken SpawnFailStalls trace must diverge from fixed DeliveryPool");
  assert_eq!(diverged_action, "scheduleDue(SpawnFailDelivery)");
}

#[test]
fn delivery_pool_runs_job_when_worker_spawn_fails() {
  if env::var_os(SPAWN_FAILURE_CHILD_ENV).is_some() {
    assert_spawn_failure_child();
    return;
  }

  let exe = env::current_exe().expect("current test binary path");
  let output = Command::new(exe)
    .env(SPAWN_FAILURE_CHILD_ENV, "1")
    .env("RUST_MIN_STACK", (usize::MAX / 2).to_string())
    .args(["--exact", "deadline::tests::delivery_pool_runs_job_when_worker_spawn_fails", "--test-threads=1"])
    .output()
    .expect("spawn child test process");
  assert!(
    output.status.success(),
    "spawn-failure child test failed:\nstdout:\n{}\nstderr:\n{}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
}

#[test]
fn delivery_pool_decision_matches_scheduling_contract() {
  assert_eq!(DeliveryPoolDecision::on_submit(0, 0), DeliveryPoolDecision::Done);
  assert_eq!(DeliveryPoolDecision::on_submit(1, 0), DeliveryPoolDecision::SpawnWorker);
  assert_eq!(DeliveryPoolDecision::on_submit(2, 1), DeliveryPoolDecision::SpawnWorker);
  assert_eq!(DeliveryPoolDecision::on_submit(1, 1), DeliveryPoolDecision::NotifyIdle);
  assert_eq!(DeliveryPoolDecision::on_submit(2, 3), DeliveryPoolDecision::NotifyIdle);

  assert_eq!(DeliveryPoolDecision::on_spawn_failure(0, 0), DeliveryPoolDecision::Done);
  assert_eq!(DeliveryPoolDecision::on_spawn_failure(0, 2), DeliveryPoolDecision::Done);
  assert_eq!(DeliveryPoolDecision::on_spawn_failure(1, 0), DeliveryPoolDecision::RunInline);
  assert_eq!(DeliveryPoolDecision::on_spawn_failure(2, 1), DeliveryPoolDecision::NotifyExisting);

  assert!(!DeliveryPoolDecision::should_retire(1, 3, 2, true));
  assert!(!DeliveryPoolDecision::should_retire(0, 3, 2, false));
  assert!(!DeliveryPoolDecision::should_retire(0, 2, 2, true));
  assert!(DeliveryPoolDecision::should_retire(0, 3, 2, true));
}

#[test]
fn drop_panicking_payloads_do_not_kill_timer_or_delivery_workers() {
  let _bad_decision = StdExecutionHost.schedule_after(Duration::ZERO, Box::new(|| panic::panic_any(DropPanics)));
  let _bad_delivery = StdExecutionHost.schedule_after(
    Duration::ZERO,
    Box::new(|| {
      Some(Box::new(|| -> () {
        panic::panic_any(DropPanics);
      }) as DeadlineJob)
    }),
  );

  let (tx, rx) = mpsc::channel::<()>();
  let _next = StdExecutionHost.schedule_after(
    Duration::from_millis(10),
    Box::new(move || {
      Some(Box::new(move || {
        let _sent = tx.send(());
      }) as DeadlineJob)
    }),
  );
  rx.recv_timeout(dilated(Duration::from_secs(2)))
    .expect("timer and delivery workers must keep advancing after drop-panicking payloads");
}

/// A panic payload that counts its drops on `drops` and, while `remaining`
/// is above zero, panics with the next link when dropped.
struct PanicChain {
  remaining: usize,
  drops: Arc<AtomicUsize>,
}

impl Drop for PanicChain {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.remaining > 0 {
      panic::panic_any(PanicChain { remaining: self.remaining - 1, drops: Arc::clone(&self.drops) });
    }
  }
}

#[test]
fn an_isolated_run_drops_the_payload_once_and_leaks_what_its_drop_throws() {
  let drops = Arc::new(AtomicUsize::new(0));
  let thrown = Arc::clone(&drops);
  let ran = run_isolated::<(), _>(move || panic::panic_any(PanicChain { remaining: 3, drops: thrown }));
  assert!(ran.is_none(), "a run that panics yields nothing");
  assert_eq!(drops.load(Ordering::SeqCst), 1, "the caught payload drops once");
  assert_eq!(Arc::strong_count(&drops), 2, "the payload its drop threw is leaked, not dropped");
}

fn assert_ord_eq_laws<T: Ord>(samples: &[T]) {
  for (i, a) in samples.iter().enumerate() {
    assert!(PartialEq::eq(a, a), "PartialEq reflexivity violated at index {i}");
    assert_eq!(a.cmp(a), CmpOrdering::Equal, "Ord reflexivity violated at index {i}");
    assert_eq!(a.partial_cmp(a), Some(CmpOrdering::Equal), "PartialOrd reflexivity violated at index {i}");
    for (j, b) in samples.iter().enumerate() {
      let ab_eq = a == b;
      let ba_eq = b == a;
      assert_eq!(ab_eq, ba_eq, "PartialEq symmetry violated at ({i}, {j})");
      let ab_cmp = a.cmp(b);
      let ba_cmp = b.cmp(a);
      assert_eq!(a.partial_cmp(b), Some(ab_cmp), "PartialOrd/Ord coherence violated at ({i}, {j})");
      assert_eq!(ab_cmp == CmpOrdering::Equal, ab_eq, "Ord/Eq coherence violated at ({i}, {j})");
      assert_eq!(ba_cmp, ab_cmp.reverse(), "Ord antisymmetry violated at ({i}, {j})");
      assert!(ab_cmp != CmpOrdering::Greater || ba_cmp != CmpOrdering::Greater, "Ord totality violated at ({i}, {j})");
      if ab_cmp != CmpOrdering::Greater && ba_cmp != CmpOrdering::Greater {
        assert!(ab_eq, "Ord <= antisymmetry violated at ({i}, {j})");
      }
      for (k, c) in samples.iter().enumerate() {
        let bc_cmp = b.cmp(c);
        let ac_cmp = a.cmp(c);
        if ab_eq && b == c {
          assert!(a == c, "PartialEq transitivity violated at ({i}, {j}, {k})");
        }
        if ab_cmp == CmpOrdering::Less && bc_cmp == CmpOrdering::Less {
          assert_eq!(ac_cmp, CmpOrdering::Less, "Ord strict transitivity violated at ({i}, {j}, {k})");
        }
        if ab_cmp != CmpOrdering::Greater && bc_cmp != CmpOrdering::Greater {
          assert_ne!(ac_cmp, CmpOrdering::Greater, "Ord non-strict transitivity violated at ({i}, {j}, {k})");
        }
      }
    }
  }
}

fn entry(at: Instant, order: u64, state_value: u8) -> Entry {
  Entry { at, order, state: Arc::new(AtomicU8::new(state_value)), decide: Box::new(|| None) }
}

fn panic_message<F: FnOnce() + panic::UnwindSafe>(f: F) -> String {
  let payload = panic::catch_unwind(f).expect_err("broken implementation must fail trait law helper");
  if let Some(msg) = payload.downcast_ref::<String>() {
    msg.clone()
  } else if let Some(msg) = payload.downcast_ref::<&'static str>() {
    String::from(*msg)
  } else {
    String::from("<non-string panic>")
  }
}

#[test]
fn deadline_entry_satisfies_ord_and_eq_trait_laws() {
  let base = Instant::now();
  let later = base + Duration::from_millis(1);
  let much_later = base + Duration::from_millis(10);

  let samples = vec![
    entry(base, 0, PENDING),
    entry(base, 0, RAN),
    entry(base, 0, CANCELLED),
    entry(base, 1, PENDING),
    entry(base, 2, RAN),
    entry(base, u64::MAX, PENDING),
    entry(later, 0, PENDING),
    entry(later, 0, CANCELLED),
    entry(later, 1, PENDING),
    entry(much_later, 0, PENDING),
    entry(much_later, u64::MAX, RAN),
  ];

  assert_ord_eq_laws(&samples);

  let mut heap = BinaryHeap::new();
  heap.push(Reverse(entry(later, 0, PENDING)));
  heap.push(Reverse(entry(base, 2, PENDING)));
  heap.push(Reverse(entry(base, 0, PENDING)));
  heap.push(Reverse(entry(base, 1, PENDING)));
  let popped: Vec<(Instant, u64)> = iter::from_fn(|| heap.pop().map(|Reverse(item)| (item.at, item.order))).collect();
  assert_eq!(popped, vec![(base, 0), (base, 1), (base, 2), (later, 0)]);
}

#[test]
fn ord_eq_law_helper_rejects_broken_implementations() {
  struct IncoherentOrdEq(u8);
  impl PartialEq for IncoherentOrdEq {
    fn eq(&self, other: &Self) -> bool {
      self.0 == other.0
    }
  }
  impl Eq for IncoherentOrdEq {}
  impl PartialOrd for IncoherentOrdEq {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
      Some(self.cmp(other))
    }
  }
  impl Ord for IncoherentOrdEq {
    fn cmp(&self, _other: &Self) -> CmpOrdering {
      CmpOrdering::Equal
    }
  }

  struct MismatchedPartialOrd(u8);
  impl PartialEq for MismatchedPartialOrd {
    fn eq(&self, other: &Self) -> bool {
      self.0 == other.0
    }
  }
  impl Eq for MismatchedPartialOrd {}
  #[expect(
    clippy::non_canonical_partial_ord_impl,
    reason = "negative control intentionally violates PartialOrd/Ord coherence"
  )]
  impl PartialOrd for MismatchedPartialOrd {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
      Some(other.0.cmp(&self.0))
    }
  }
  impl Ord for MismatchedPartialOrd {
    fn cmp(&self, other: &Self) -> CmpOrdering {
      self.0.cmp(&other.0)
    }
  }

  struct NonAntisymmetricOrd(u8);
  impl PartialEq for NonAntisymmetricOrd {
    fn eq(&self, other: &Self) -> bool {
      self.0 == other.0
    }
  }
  impl Eq for NonAntisymmetricOrd {}
  impl PartialOrd for NonAntisymmetricOrd {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
      Some(self.cmp(other))
    }
  }
  impl Ord for NonAntisymmetricOrd {
    fn cmp(&self, other: &Self) -> CmpOrdering {
      if self.0 == other.0 {
        CmpOrdering::Equal
      } else {
        CmpOrdering::Less
      }
    }
  }

  struct NonTransitiveOrd(u8);
  impl PartialEq for NonTransitiveOrd {
    fn eq(&self, other: &Self) -> bool {
      self.0 == other.0
    }
  }
  impl Eq for NonTransitiveOrd {}
  impl PartialOrd for NonTransitiveOrd {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
      Some(self.cmp(other))
    }
  }
  impl Ord for NonTransitiveOrd {
    fn cmp(&self, other: &Self) -> CmpOrdering {
      match (self.0, other.0) {
        | (a, b) if a == b => CmpOrdering::Equal,
        | (0, 1) | (1, 2) | (2, 0) => CmpOrdering::Less,
        | _ => CmpOrdering::Greater,
      }
    }
  }

  let msg = panic_message(|| assert_ord_eq_laws(&[IncoherentOrdEq(0), IncoherentOrdEq(1)]));
  assert!(msg.contains("Ord/Eq coherence"), "unexpected message: {msg}");

  let msg = panic_message(|| assert_ord_eq_laws(&[MismatchedPartialOrd(0), MismatchedPartialOrd(1)]));
  assert!(msg.contains("PartialOrd/Ord coherence"), "unexpected message: {msg}");

  let msg = panic_message(|| assert_ord_eq_laws(&[NonAntisymmetricOrd(0), NonAntisymmetricOrd(1)]));
  assert!(msg.contains("Ord antisymmetry"), "unexpected message: {msg}");

  let msg = panic_message(|| assert_ord_eq_laws(&[NonTransitiveOrd(0), NonTransitiveOrd(1), NonTransitiveOrd(2)]));
  assert!(msg.contains("Ord strict transitivity"), "unexpected message: {msg}");
}
