// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The clock stops each delayed cache edit after it has acquired a snapshot.

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fraktor_actor_kernel::kernel::io::dns::dns_protocol::Resolved;
use fraktor_actor_kernel::kernel::io::dns::SimpleDnsCache;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::replay_trail::{differences_after, Compared, Differences, Fields, Trail};
use super::replay_walks::walks;
use crate::{mode_of_the_run, Key, Policy, Taken};

const MODEL: (&str, &str, &str) =
  ("../kernel/specs/impl/simple_dns_cache_snapshot_impl.qnt", "simple_dns_cache_snapshot_impl", "0x35");

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answers {
  old_at_zero: bool,
  new_at_four: bool,
}

#[derive(Debug, Deserialize)]
struct Snapshot {
  current: Answers,
  reads: usize,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Snapshot,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("oldAtZero", self.state.current.old_at_zero.to_string()),
      ("newAtFour", self.state.current.new_at_four.to_string()),
      ("reads", self.state.reads.to_string()),
    ]
  }
}

enum Event {
  Reading(Sender<()>),
  Returned,
}

#[derive(Default)]
struct PausingClock {
  millis: AtomicU64,
  next: Mutex<Option<Sender<Event>>>,
}

impl Clock for PausingClock {
  fn monotonic(&self) -> Duration {
    let now = Duration::from_millis(self.millis.load(Ordering::Relaxed));
    let pause = self.next.lock().unwrap().take();
    if let Some(events) = pause {
      let (resume, wait) = channel();
      events.send(Event::Reading(resume)).unwrap();
      wait.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("resume snapshot edit");
    }
    now
  }
}

struct Race {
  clock: Arc<PausingClock>,
  cache: Arc<SimpleDnsCache>,
  worker: Option<JoinHandle<()>>,
  events: (Sender<Event>, Receiver<Event>),
  resume: Option<Sender<()>>,
  reads: usize,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

fn put(cache: &SimpleDnsCache, key: Key) {
  let request = key.request();
  let answer = Arc::new(Resolved::new(request.name(), Vec::new()));
  cache.put(request, answer, Policy::Ttl(2).of_the_cache());
}

impl Race {
  fn new(trail: &Rc<RefCell<Trail>>, taken: &Rc<RefCell<Taken>>) -> Self {
    let clock = Arc::new(PausingClock::default());
    let cache = Arc::new(SimpleDnsCache::new(Arc::<PausingClock>::clone(&clock), &SpinLockFactory));
    put(&cache, Key::FirstIp);
    Self {
      clock,
      cache,
      worker: None,
      events: channel(),
      resume: None,
      reads: 0,
      trail: Rc::clone(trail),
      taken: Rc::clone(taken),
    }
  }

  fn start(&mut self, edit: fn(&SimpleDnsCache)) {
    self.clock.millis.store(2, Ordering::Relaxed);
    *self.clock.next.lock().unwrap() = Some(self.events.0.clone());
    let cache = Arc::clone(&self.cache);
    let events = self.events.0.clone();
    self.worker = Some(thread::spawn(move || {
      edit(&cache);
      events.send(Event::Returned).unwrap();
    }));
    self.wait_for_worker();
  }

  fn wait_for_worker(&mut self) {
    let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    match self.events.1.recv_timeout(timeout).expect("clock read or return") {
      | Event::Reading(resume) => {
        self.reads += 1;
        self.resume = Some(resume);
      },
      | Event::Returned => {
        *self.clock.next.lock().unwrap() = None;
        self.worker.take().unwrap().join().unwrap();
      },
    }
  }

  fn resume_edit(&mut self) {
    self.resume.take().expect("paused edit").send(()).unwrap();
    self.wait_for_worker();
  }

  fn cached_at(&self, key: Key, millis: u64) -> bool {
    self.clock.millis.store(millis, Ordering::Relaxed);
    self.cache.cached(&key.request()).is_some()
  }
}

impl Drop for Race {
  fn drop(&mut self) {
    if let Some(resume) = self.resume.take() {
      let _ = resume.send(());
    }
    if let Some(worker) = self.worker.take() {
      let _ = worker.join();
    }
  }
}

impl ReplayDriver for Race {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    self.clock.millis.store(3, Ordering::Relaxed);
    match action {
      | "init" => *self = Self::new(&self.trail, &self.taken),
      | "readPut" => self.start(|cache| put(cache, Key::SecondIp)),
      | "readCleanup" => self.start(SimpleDnsCache::cleanup),
      | "competingPut" => put(&self.cache, Key::SecondIp),
      | "competingCleanup" => self.cache.cleanup(),
      | "rejectStale" | "mutantPublishStale" => {
        *self.clock.next.lock().unwrap() = Some(self.events.0.clone());
        self.resume_edit();
        // The mutant returns here. Compare both completed calls, including the real retry.
        if action == "mutantPublishStale" && self.resume.is_some() {
          self.resume_edit();
        }
      },
      | "publishRetry" => self.resume_edit(),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let current =
      Answers { old_at_zero: self.cached_at(Key::FirstIp, 0), new_at_four: self.cached_at(Key::SecondIp, 4) };
    let state = Snapshot { current, reads: self.reads };
    Ok(Compared::observed(Observed { state }, &self.trail))
  }
}

impl State<Race> for Compared<Observed> {
  fn from_driver(driver: &Race) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Race {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::default();
  let taken = Rc::default();
  let driver = Race::new(&trail, &taken);
  let config = walks(MODEL, step, (samples, steps));
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (count, differences) = trail.borrow().outcome();
  assert_eq!(count, samples * (steps + 1), "{step} replays every step of every race");
  (taken.take(), differences)
}

fn assert_retries(mode: ReplayMode) {
  let (taken, differences) = replay("step", (8, 4), mode);
  assert!(differences.is_empty(), "snapshot publication differs: {differences:#?}");
  let actions = ["init", "readPut", "readCleanup", "competingPut", "competingCleanup", "rejectStale", "publishRetry"];
  assert_eq!(taken, actions.map(str::to_owned).into(), "both writers lose a race and retry");
}

fn assert_rejects_stale_cleanup(mode: ReplayMode) {
  let (_, differences) = replay("mutantStep", (1, 3), mode);
  assert_eq!(
    differences,
    differences_after("mutantPublishStale", &[("newAtFour", "false", "true"), ("reads", "1", "2")]),
    "the stale sweep loses the winning put and skips the second clock read",
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn snapshot_retries_match_quint() {
  assert_retries(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rejects_stale_cleanup_publication() {
  assert_rejects_stale_cleanup(mode_of_the_run());
}

#[test]
fn snapshot_retries_match_cached_walks() {
  assert_retries(ReplayMode::Cache);
}

#[test]
fn rejects_cached_stale_cleanup_publication() {
  assert_rejects_stale_cleanup(ReplayMode::Cache);
}
