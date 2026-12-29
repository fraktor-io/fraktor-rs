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

//! Replays `test_probe_poison_pill_contract.qnt` on a real `TestProbe`.

// Replays the named runs of `crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt`
// from `test_probe_poison_pill_traces.json` (written by
// `python3 scripts/quint_run_fixtures.py test_probe_poison_pill`) on two real
// probes: a watcher and the target it may watch.
//
// After each step the replay drains both probes' queues and keeps the counts,
// so a read never changes what a later step observes. `running` is whether the
// system still has the target, `queued` and `pillQueued` count what reached
// the target's queue, `terminated` counts the watcher's `Terminated` for
// the target, and `senderFailed` is whether a sender on another thread
// panicked.
//
// `sendPoisonPillFromAnotherThread` sends the pill from a new thread that a
// relay actor starts and joins inside its own `receive`, so the thread that
// drives the system holds its permit for the whole send (#1191).
//
// The negative controls replay the runs of the copy whose pill is queued as a
// message and leaves the probe running, the behavior before #1166, and of the
// copy whose sender on another thread enters the system, fails, and leaves
// the probe running, the behavior before #1191.

use core::time::Duration;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::{ReceiveWhile, TestProbe};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const DRAIN: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  running: bool,
  watched: bool,
  queued: u32,
  pill_queued: bool,
  terminated: u32,
  sender_failed: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  probe: Observed,
}

struct Replay {
  system: ActorSystem,
  watcher: TestProbe,
  target: TestProbe,
  target_ref: ActorRef,
  relay: ActorRef,
  sender_failed: Arc<AtomicBool>,
  observed: Observed,
}

struct PillFromAnotherThread(ActorRef);

struct Relay {
  sender_failed: Arc<AtomicBool>,
}

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(PillFromAnotherThread(target)) = message.downcast_ref::<PillFromAnotherThread>() else {
      return Ok(());
    };
    let target = target.clone();
    let sender = context.self_ref();
    let sent = thread::spawn(move || target.tell(PoisonPill, sender)).join();
    if sent.is_err() {
      self.sender_failed.store(true, Ordering::SeqCst);
    };
    Ok(())
  }
}

impl Replay {
  fn new() -> Self {
    let mut system = ActorSystem::new("TestProbePoisonPillMbt", Arc::new(ChannelBoundary::new()));
    let watcher = TestProbe::with_name(&mut system, "watcher");
    let target = TestProbe::with_name(&mut system, "target");
    let target_ref = target.ref_handle();
    let sender_failed = Arc::new(AtomicBool::new(false));
    let relay = system.actor_of(Props::new({
      let sender_failed = Arc::clone(&sender_failed);
      move || Relay { sender_failed: Arc::clone(&sender_failed) }
    }));
    let observed =
      Observed { running: true, watched: false, queued: 0, pill_queued: false, terminated: 0, sender_failed: false };
    Self { system, watcher, target, target_ref, relay, sender_failed, observed }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "watchTarget" => {
        self.watcher.watch(&self.target_ref);
        self.observed.watched = true;
      },
      | "sendMessage" => self.watcher.send(&self.target_ref, "message"),
      | "sendPoisonPill" => self.watcher.send(&self.target_ref, PoisonPill),
      | "sendPoisonPillFromAnotherThread" => {
        self.watcher.send(&self.relay, PillFromAnotherThread(self.target_ref.clone()));
      },
      | other => panic!("unmapped Quint action {other}"),
    }
  }

  fn observe(&mut self) -> Observed {
    let target_ref = self.target_ref.clone();
    let terminated = self.watcher.receive_while(ReceiveWhile::new().max(DRAIN).idle(DRAIN), |message: &Message| {
      Some(message.downcast_ref::<Terminated>().is_some_and(|terminated| *terminated.target() == target_ref))
    });
    self.observed.terminated += count(&terminated);
    let pills = self.target.receive_while(ReceiveWhile::new().max(DRAIN).idle(DRAIN), |message: &Message| {
      Some(message.downcast_ref::<PoisonPill>().is_some())
    });
    self.observed.pill_queued |= pills.iter().any(|pill| *pill);
    self.observed.queued += count(&pills.iter().map(|pill| !pill).collect::<Vec<_>>());
    self.observed.running = !self.system.is_actor_terminated(&self.target_ref);
    self.observed.sender_failed = self.sender_failed.load(Ordering::SeqCst);
    self.observed
  }
}

fn count(flags: &[bool]) -> u32 {
  u32::try_from(flags.iter().filter(|flag| **flag).count()).expect("a run sends few messages")
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Diverged> {
  let mut replay = Replay::new();
  for row in rows {
    replay.step(&row.action);
    let probe = replay.observe();
    if probe != row.state {
      return Err(Diverged { step: row.action.clone(), model: row.state, probe });
    }
  }
  Ok(())
}

#[test]
fn test_probe_poison_pill_replays_the_selected_runs() {
  for (run, rows) in runs(include_str!("test_probe_poison_pill_traces.json")) {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

#[test]
fn test_probe_poison_pill_rejects_the_queued_pill() {
  for (run, rows) in runs(include_str!("test_probe_poison_pill_pill_is_a_message_traces.json")) {
    match replay(&rows) {
      | Err(Diverged { step, model, probe })
        if step == "sendPoisonPill" && model.running && !probe.running && !probe.pill_queued => {},
      | Ok(()) => panic!("{run}: the probe follows the queued pill"),
      | Err(diverged) => panic!("{run}: the probe must stop at the first pill: {diverged:?}"),
    }
  }
}

#[test]
fn test_probe_poison_pill_rejects_the_sender_entering_the_system() {
  for (run, rows) in runs(include_str!("test_probe_poison_pill_sender_enters_the_system_traces.json")) {
    match replay(&rows) {
      | Err(Diverged { step, model, probe })
        if step == "sendPoisonPillFromAnotherThread"
          && model.sender_failed
          && model.running
          && !probe.sender_failed
          && !probe.running => {},
      | Ok(()) => panic!("{run}: the probe follows the sender that entered the system"),
      | Err(diverged) => panic!("{run}: the probe must stop without failing the sender: {diverged:?}"),
    }
  }
}
