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

//! Replay remote death watch through the coordinator and a clock-driven phi detector.

use std::{collections::BTreeMap, fmt::Debug, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, WatcherEffect, WatcherStats},
};
use fraktor_remote_testkit::FakeClock;
use serde::Deserialize;

type Detector = PhiAccrualFailureDetector<FakeClock>;
type Coordinator = RemoteDeathWatch<Box<dyn FnMut() -> Detector>, Detector>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  a: u32,
  b: u32,
  uid: u64,
  pending_a: bool,
  pending_b: bool,
  output: Vec<String>,
}

#[derive(Debug, PartialEq)]
enum Output {
  Effect(WatcherEffect),
  Event(DeathWatchEvent),
  Started(bool),
}

fn actor(port: u16, uid: u64) -> RemoteActorRefId {
  RemoteActorRefId::new(Address::with_host_port("pekko", "system", "localhost", port), format!("/user/{uid}"), uid)
}

fn peer_a() -> RemoteActorRefId {
  actor(2552, 10)
}
fn peer_b() -> RemoteActorRefId {
  actor(2553, 20)
}
fn observer(id: u64) -> RemoteActorRefId {
  actor(2551, id)
}

fn termination(watcher: u64, watchee: RemoteActorRefId, confirmed: bool, lost: bool) -> DeathWatchEvent {
  DeathWatchEvent::Terminated {
    watcher: observer(watcher),
    watchee,
    existence_confirmed: confirmed,
    address_terminated: lost,
  }
}

fn identity(actor_ref: Option<RemoteActorRefId>) -> DeathWatchEvent {
  DeathWatchEvent::ActorIdentity { correlation_id: "query".into(), actor_ref }
}

fn expected(label: &str) -> Output {
  let a = peer_a();
  let b = peer_b();
  match label {
    | "watchA" => Output::Effect(WatcherEffect::SendWatch { watchee: a }),
    | "watchB" => Output::Effect(WatcherEffect::SendWatch { watchee: b }),
    | "rewatchA" => Output::Effect(WatcherEffect::ReWatch { watchee: a }),
    | "scheduleA" => Output::Effect(WatcherEffect::ScheduleExpectedFirstHeartbeat { address: a.address().clone() }),
    | "scheduleB" => Output::Effect(WatcherEffect::ScheduleExpectedFirstHeartbeat { address: b.address().clone() }),
    | "beatA" => Output::Effect(WatcherEffect::SendHeartbeat { address: a.address().clone() }),
    | "beatB" => Output::Effect(WatcherEffect::SendHeartbeat { address: b.address().clone() }),
    | "startedB" => Output::Started(true),
    | "foundA" => Output::Event(identity(Some(a))),
    | "missingB" => Output::Event(identity(None)),
    | "confirmed1" => Output::Event(termination(1, a, true, false)),
    | "confirmed2" => Output::Event(termination(2, a, true, false)),
    | "unconfirmedB" => Output::Event(termination(1, b, false, false)),
    | "lost1" => Output::Event(termination(1, a, false, true)),
    | "lost2" => Output::Event(termination(2, a, false, true)),
    | "lostB" => Output::Event(termination(1, b, false, true)),
    | "downA" => Output::Event(DeathWatchEvent::DetectedUnreachable { address: a.address().clone() }),
    | "downB" => Output::Event(DeathWatchEvent::DetectedUnreachable { address: b.address().clone() }),
    | "unknownB" => Output::Event(DeathWatchEvent::QuarantineIgnoredUnknownUid { address: b.address().clone() }),
    | "quarantine11" | "quarantine22" => Output::Event(DeathWatchEvent::Quarantine {
      address: a.address().clone(),
      uid: if label == "quarantine11" { 11 } else { 22 },
    }),
    | _ => panic!("unknown output {label}"),
  }
}

fn apply(dw: &mut Coordinator, clock: &FakeClock, action: &str) -> Vec<Output> {
  let a = peer_a();
  let b = peer_b();
  let effects = |v: Vec<_>| v.into_iter().map(Output::Effect).collect();
  let events = |v: Vec<_>| v.into_iter().map(Output::Event).collect();
  let reply = |v: Option<_>| v.into_iter().map(Output::Event).collect();
  match action {
    | "init" => vec![],
    | "watchA" => effects(dw.watch(a, observer(1))),
    | "secondObserver" => effects(dw.watch(a, observer(2))),
    | "watchB" => effects(dw.watch(b, observer(1))),
    | "identifyA" | "identifyB" => {
      dw.send_identify(if action == "identifyA" { &a } else { &b }, "query");
      vec![]
    },
    | "replyA" => reply(dw.receive_actor_identity(a.address(), "query", Some(a.clone()))),
    | "replyB" => reply(dw.receive_actor_identity(b.address(), "query", None)),
    | "wrongCorrelation" => reply(dw.receive_actor_identity(a.address(), "other", None)),
    | "terminateA" => events(dw.terminated(&a, true)),
    | "terminateB" => events(dw.terminated(&b, false)),
    | "tick" => effects(dw.heartbeat_tick()),
    | "firstB" => vec![Output::Started(dw.trigger_first_heartbeat(b.address()))],
    | "heartbeat(11)" => effects(dw.receive_heartbeat_rsp(a.address(), 11)),
    | "heartbeat(22)" => effects(dw.receive_heartbeat_rsp(a.address(), 22)),
    | "expire" => {
      clock.advance(Duration::from_secs(30));
      events(dw.reap_unreachable())
    },
    | "reapAgain" => events(dw.reap_unreachable()),
    | _ => panic!("unknown action {action}"),
  }
}

fn compare<T: PartialEq + Debug>(field: &str, want: T, got: T) -> Result<(), String> {
  if want == got {
    Ok(())
  } else {
    Err(format!("{field}: expected {want:?}, actual {got:?}"))
  }
}

// Replay a fresh prefix because resolving identities and expiring detectors consume state.
fn check_prefix(prefix: &[Step]) -> Result<(), String> {
  let clock = FakeClock::new(1_000_000);
  let source = clock.clone();
  let factory: Box<dyn FnMut() -> Detector> =
    Box::new(move || Detector::new(PhiAccrualSettings::default(), source.clone()).expect("valid settings"));
  let mut dw = Coordinator::new(FailureDetectorRegistry::new(factory));
  let mut output = Vec::new();
  for step in prefix {
    output = apply(&mut dw, &clock, &step.action);
  }
  let step = prefix.last().expect("nonempty prefix");
  compare("output", step.output.iter().map(|s| expected(s)).collect(), output)?;
  let a = peer_a();
  let b = peer_b();
  compare("a", step.a, dw.watcher().node_state(a.address()).watched_count())?;
  compare("b", u32::from(step.b > 0), dw.watcher().node_state(b.address()).watched_count())?;
  let stats =
    WatcherStats::counts(step.a as usize + usize::from(step.b > 0), usize::from(step.a > 0) + usize::from(step.b > 0));
  compare("stats", stats, dw.watcher().stats())?;
  let started = dw.trigger_first_heartbeat(b.address());
  let watched = dw.watcher().node_state(b.address()).watched_count() > 0;
  compare(
    "b monitoring",
    step.b,
    if started {
      1
    } else if watched {
      2
    } else {
      0
    },
  )?;
  for (field, peer, pending) in [("pendingA", &a, step.pending_a), ("pendingB", &b, step.pending_b)] {
    compare(field, pending.then(|| identity(None)), dw.receive_actor_identity(peer.address(), "query", None))?;
    compare(field, None, dw.receive_actor_identity(peer.address(), "query", None))?;
  }
  clock.advance(Duration::from_secs(30));
  let quarantines = dw
    .reap_unreachable()
    .into_iter()
    .filter_map(|event| match event {
      | DeathWatchEvent::Quarantine { address, uid } => Some((address, uid)),
      | _ => None,
    })
    .collect::<Vec<_>>();
  let known = (step.uid != 0).then(|| (a.address().clone(), step.uid));
  compare("uid", known.into_iter().collect(), quarantines)
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).expect("Quint fixture");
  if runs.is_empty() {
    return Err("empty fixture".into());
  }
  for (run, steps) in runs {
    if steps.first().is_none_or(|s| s.action != "init") {
      return Err(format!("{run} missing init"));
    }
    for (i, step) in steps.iter().enumerate() {
      check_prefix(&steps[..=i]).map_err(|error| format!("{run} step {i} {} {error}", step.action))?;
    }
  }
  Ok(())
}

#[test]
fn remote_death_watch_replies_runs_replay() {
  replay(include_str!("remote_death_watch_replies_traces.json")).unwrap();
}

#[test]
fn remote_death_watch_replies_rejects_mutants() {
  for (json, divergence) in [
    (include_str!("remote_death_watch_replies_duplicate_identity_traces.json"), "identityTest step 6 replyA output:"),
    (include_str!("remote_death_watch_replies_lost_observer_traces.json"), "terminationTest step 4 terminateA output:"),
    (include_str!("remote_death_watch_replies_repeat_rewatch_traces.json"), "restartTest step 7 heartbeat(11) output:"),
    (include_str!("remote_death_watch_replies_stale_uid_traces.json"), "restartTest step 9 expire output:"),
  ] {
    let error = replay(json).expect_err(divergence);
    assert!(error.starts_with(divergence), "expected {divergence}, got {error}");
  }
}
