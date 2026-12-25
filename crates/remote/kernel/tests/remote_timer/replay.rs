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

//! Replay of `specs/interface/remote_timer_contract.qnt` on the timers of an owner whose actor system
//! schedules them (#2802).

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_remote_kernel::kernel::timer::{RemoteTimerSignal, SchedulerRemoteTimer};
use fraktor_remote_port::{RemoteTimerPort, TimerKey};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, Picks, Replayed, TestNode};

/// One unit of time of the spec.
const UNIT: Duration = Duration::from_millis(100);
/// Every delay ends in the middle of a unit, so that a tick of the scheduler cannot move it into the next.
const EARLY: Duration = Duration::from_millis(50);

const KEYS: [(&str, TimerKey); 2] = [("timeout", TimerKey::HandshakeTimeout), ("retry", TimerKey::HandshakeRetry)];

/// The mailbox of the owner: the replay decides when the owner takes a signal out.
#[derive(Default)]
struct Inbox(Mutex<VecDeque<RemoteTimerSignal>>);

struct Owner(Arc<Inbox>);

impl Actor for Owner {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let signal = message.downcast_ref::<RemoteTimerSignal>().expect("only signals").clone();
    self.0 .0.lock().expect("inbox").push_back(signal);
    Ok(())
  }
}

struct Harness {
  node: TestNode,
  inbox: Arc<Inbox>,
  /// `None` after the stop.
  timers: Option<SchedulerRemoteTimer>,
  ran: [u32; 2],
}

impl Harness {
  fn new() -> Self {
    let mut node = TestNode::driven("timers");
    let inbox = Arc::<Inbox>::default();
    let shared = Arc::clone(&inbox);
    let owner = node.system.actor_of(Props::new(move || Owner(Arc::clone(&shared))));
    node.system.run_until_idle();
    let timers = SchedulerRemoteTimer::new(node.system.scheduler(), node.system.default_task_executor(), owner);
    Self { node, inbox, timers: Some(timers), ran: [0; 2] }
  }

  fn timers(&mut self) -> &mut SchedulerRemoteTimer {
    self.timers.as_mut().expect("the owner has not stopped")
  }

  fn handle(&mut self, index: usize) {
    let mut waiting = self.inbox.0.lock().expect("inbox");
    let at = waiting.iter().position(|signal| signal.key() == KEYS[index].1).expect("a firing waits");
    let signal = waiting.remove(at).expect("the position is valid");
    drop(waiting);
    let Some(timers) = &mut self.timers else { return };
    if let Some(key) = timers.accept(&signal).expect("the scheduler took every timer") {
      assert_eq!(key, KEYS[index].1);
      self.ran[index] += 1;
    }
  }
}

fn delay(picks: &Picks<'_>) -> Duration {
  UNIT * picks.get::<u32>("delay") - EARLY
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let index = || KEYS.iter().position(|(name, _)| *name == picks.get::<String>("key")).expect("a key of the spec");
    match action {
      | init if init.starts_with("init") => {
        self.node.system.terminate();
        self.node.system.run_until_idle();
        *self = Self::new();
      },
      | "scheduleOnce" => self.timers().schedule_once(KEYS[index()].1, delay(picks)),
      | "scheduleRepeating" => self.timers().schedule_with_fixed_delay(KEYS[index()].1, delay(picks)),
      | "cancel" => self.timers().cancel(KEYS[index()].1),
      | "timePasses" => self.node.advance(UNIT),
      | "handle" => self.handle(index()),
      | "stop" => self.timers = None,
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.node.system.run_until_idle();
  }

  fn observe(&self) -> Value {
    let waiting = self.inbox.0.lock().expect("inbox");
    let view = |index: usize| {
      let key = KEYS[index].1;
      json!({
        "active": self.timers.as_ref().is_some_and(|timers| timers.is_active(key)),
        "waiting": waiting.iter().filter(|signal| signal.key() == key).count(),
        "ran": self.ran[index],
      })
    };
    json!({ "s": { "timeout": view(0), "retry": view(1) } })
  }
}

fn config(init: &str, max_samples: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_timer {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_timer_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(max_samples),
      max_steps: Some(25),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_timer_matches_quint_spec() {
  let (driver, log) = drive("init", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_timer_contract/init")
  } else {
    run_test(driver, config("init", 200))
  };
  let actions = log.assert_followed(outcome);
  let all = ["cancel", "handle", "init", "scheduleOnce", "scheduleRepeating", "stop", "timePasses"];
  assert_eq!(actions, all.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at an action the rule is about, and only on
/// what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_timer_rejects_each_mutant() {
  let active = &["s.timeout.active", "s.retry.active"];
  let waiting = &["s.timeout.waiting", "s.retry.waiting"];
  for (init, action, governed) in [
    // A stale firing also takes the key away from the timer that has it now.
    ("initRunsStaleFirings", "handle", &["s.timeout", "s.retry"]),
    ("initSingleShotStaysActive", "handle", active),
    ("initRepeatsOnlyOnce", "timePasses", waiting),
    ("initCancelIsIgnored", "cancel", active),
    ("initTimersOutliveTheStage", "stop", active),
  ] {
    let (driver, log) = drive(init, Harness::new());
    let entry_id = format!("remote_timer_contract/{init}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init, 200)) };
    log.assert_rejected(outcome, &[action], governed);
  }
}
