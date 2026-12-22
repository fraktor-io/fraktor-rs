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

//! Replay the detector and unknown-host paths of RemoteDeathWatchSpec against two peers.

use std::{cell::Cell, collections::BTreeMap, rc::Rc};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, RemoteWatcher, WatcherEffect},
};
use fraktor_remote_port::RemoteClockPort;

#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

impl ManualClock {
  fn new() -> Self {
    Self(Rc::new(Cell::new(1_000_000)))
  }

  fn advance_ms(&self, ms: u64) {
    self.0.set(self.0.get() + ms * 1_000_000);
  }
}

impl RemoteClockPort for ManualClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

type Factory = Box<dyn FnMut() -> PhiAccrualFailureDetector<ManualClock>>;
type TestDeathWatch = RemoteDeathWatch<Factory, PhiAccrualFailureDetector<ManualClock>>;

fn registry(clock: &ManualClock) -> FailureDetectorRegistry<Address, Factory, PhiAccrualFailureDetector<ManualClock>> {
  let clock = clock.clone();
  FailureDetectorRegistry::new(Box::new(move || {
    PhiAccrualFailureDetector::new(PhiAccrualSettings::default(), clock.clone()).expect("valid detector")
  }))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  op: String,
  a: u32,
  b: u32,
  fired: bool,
  effects: Vec<String>,
  events: Vec<String>,
}

struct Peers {
  a: RemoteActorRefId,
  b: RemoteActorRefId,
  one: RemoteActorRefId,
  two: RemoteActorRefId,
}

impl Peers {
  fn new() -> Self {
    let actor = |name, port, uid| {
      RemoteActorRefId::new(Address::with_host_port("pekko", name, "localhost", port), "/user/actor", uid)
    };
    Self { a: actor("A", 2551, 1), b: actor("B", 2552, 2), one: actor("Local", 2553, 3), two: actor("Local", 2553, 4) }
  }

  fn effect(&self, name: &str) -> WatcherEffect {
    let a = self.a.address().clone();
    let b = self.b.address().clone();
    match name {
      | "watchA" => WatcherEffect::SendWatch { watchee: self.a.clone() },
      | "watchB" => WatcherEffect::SendWatch { watchee: self.b.clone() },
      | "rewatchB" => WatcherEffect::ReWatch { watchee: self.b.clone() },
      | "scheduleA" => WatcherEffect::ScheduleExpectedFirstHeartbeat { address: a },
      | "scheduleB" => WatcherEffect::ScheduleExpectedFirstHeartbeat { address: b },
      | "probeA" => WatcherEffect::SendHeartbeat { address: a },
      | "probeB" => WatcherEffect::SendHeartbeat { address: b },
      | "unknownA" => WatcherEffect::Quarantine { address: a, uid: None, harmless: false },
      | "quarantine9" => WatcherEffect::Quarantine { address: b, uid: Some(9), harmless: false },
      | "publishA" => WatcherEffect::PublishAddressTerminated { address: a },
      | "publishB" => WatcherEffect::PublishAddressTerminated { address: b },
      | _ => panic!("unknown effect {name}"),
    }
  }

  fn event(&self, name: &str) -> DeathWatchEvent {
    let terminated = |watcher, watchee| DeathWatchEvent::Terminated {
      watcher,
      watchee,
      existence_confirmed: false,
      address_terminated: true,
    };
    match name {
      | "detectA" => DeathWatchEvent::DetectedUnreachable { address: self.a.address().clone() },
      | "detectB" => DeathWatchEvent::DetectedUnreachable { address: self.b.address().clone() },
      | "ignoreA" => DeathWatchEvent::QuarantineIgnoredUnknownUid { address: self.a.address().clone() },
      | "quarantine9" | "quarantine7" => DeathWatchEvent::Quarantine {
        address: self.b.address().clone(),
        uid: if name == "quarantine9" { 9 } else { 7 },
      },
      | "terminateA1" => terminated(self.one.clone(), self.a.clone()),
      | "terminateA2" => terminated(self.two.clone(), self.a.clone()),
      | "terminateB" => terminated(self.one.clone(), self.b.clone()),
      | "absentA" | "absentB" => DeathWatchEvent::ActorIdentity { correlation_id: name.into(), actor_ref: None },
      | _ => panic!("unknown event {name}"),
    }
  }
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn replay(trace: &[Step]) -> Result<(), Divergence> {
  let clock = ManualClock::new();
  let mut dw = TestDeathWatch::new(registry(&clock));
  // The coordinator consumes quarantine and publication effects inside reap_unreachable.
  let mut raw = RemoteWatcher::new(registry(&clock));
  let peers = Peers::new();
  let a = peers.a.address();
  let b = peers.b.address();
  for (step, row) in trace.iter().enumerate() {
    let mut effects = Vec::new();
    let mut events = Vec::new();
    let mut fired = false;
    match row.action.as_str() {
      | "init" if step == 0 => {},
      | "watchA" | "shareA" | "watchB" => {
        let target = if row.action == "watchB" { &peers.b } else { &peers.a };
        let watcher = if row.action == "shareA" { &peers.two } else { &peers.one };
        effects = dw.watch(target.clone(), watcher.clone());
        assert_eq!(raw.watch_remote(target.clone(), watcher.clone()).1, effects, "step {step} watch effects");
      },
      | "tick" | "monitored" => {
        effects = dw.heartbeat_tick();
        assert_eq!(raw.heartbeat_tick(), effects, "step {step} heartbeat effects");
      },
      | "firstA" | "repeatA" | "lateB" => {
        let addr = if row.action == "lateB" { b } else { a };
        fired = dw.trigger_first_heartbeat(addr);
        assert_eq!(raw.trigger_first_heartbeat(addr), fired, "step {step} fired");
      },
      | "reply7" | "reply9" => {
        let uid = if row.action == "reply7" { 7 } else { 9 };
        effects = dw.receive_heartbeat_rsp(b, uid);
        assert_eq!(raw.receive_heartbeat_rsp(b, uid), effects, "step {step} response effects");
      },
      | "healthy" | "expire" | "reapAgain" => {
        if row.action == "expire" {
          clock.advance_ms(60_000);
        }
        events = dw.reap_unreachable();
        effects = raw.reap_unreachable();
        assert_eq!(raw.finish_address_terminated_publication(), Vec::new(), "step {step} deferred commands");
      },
      | "identifyA" => dw.send_identify(&peers.a, "absentA"),
      | "identifyB" => dw.send_identify(&peers.b, "absentB"),
      | "unknownA" | "retryA" => events = dw.handle_unknown_host(a),
      | "unknownB" => events = dw.handle_unknown_host(b),
      | other => panic!("unknown action {other}"),
    }
    macro_rules! compare {
      ($field:literal, $expected:expr, $actual:expr) => {{
        let (expected, actual) = ($expected, $actual);
        if expected != actual {
          return Err(Divergence {
            step,
            action: row.action.clone(),
            field: $field,
            expected: format!("{expected:?}"),
            actual: format!("{actual:?}"),
          });
        }
      }};
    }
    let watcher = dw.watcher();
    compare!("op", &row.op, &row.action);
    compare!("a", row.a, watcher.node_state(a).watched_count());
    compare!("b", row.b, watcher.node_state(b).watched_count());
    compare!("watching", (row.a + row.b) as usize, watcher.stats().watching());
    compare!("nodes", usize::from(row.a > 0) + usize::from(row.b > 0), watcher.stats().watching_nodes());
    compare!("fired", row.fired, fired);
    compare!("effects", row.effects.iter().map(|s| peers.effect(s)).collect::<Vec<_>>(), effects);
    compare!("events", row.events.iter().map(|s| peers.event(s)).collect::<Vec<_>>(), events);
    compare!("publishing", false, watcher.is_publishing_address_terminated());
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Step>> {
  serde_json::from_str(json).expect("Quint traces")
}

#[test]
fn remote_death_watch_runs_replay() {
  let runs = traces(include_str!("remote_death_watch_traces.json"));
  for (run, length) in [("detectorTest", 14), ("resolutionTest", 9)] {
    assert_eq!(runs[run].len(), length, "{run} trace length");
    replay(&runs[run]).unwrap();
  }
}

#[test]
fn remote_death_watch_rejects_mutants() {
  for (json, run, step, action, field) in [
    (include_str!("remote_death_watch_repeat_timer_traces.json"), "detectorTest", 6, "repeatA", "fired"),
    (include_str!("remote_death_watch_stale_uid_traces.json"), "detectorTest", 12, "expire", "events"),
    (include_str!("remote_death_watch_duplicate_identity_traces.json"), "resolutionTest", 7, "retryA", "events"),
  ] {
    let err = replay(&traces(json)[run]).expect_err("mutant must diverge");
    assert_eq!((err.step, err.action.as_str(), err.field), (step, action, field));
    assert_ne!(err.expected, err.actual, "step {step} {action} {field}");
    eprintln!("step {step} {action} {field}: expected {}, actual {}", err.expected, err.actual);
  }
}
