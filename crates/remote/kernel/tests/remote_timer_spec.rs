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

//! The timer cases of `GraphStageTimersSpec.scala` (Pekko v2.0.0) on [`SchedulerRemoteTimer`], which
//! gives the timers of `TimerGraphStageLogic` to the lanes of a remote association.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

mod remote_timer {
  mod replay;
}

use std::{
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, scheduler::ScheduleError, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  control::UniqueAddress,
  handshake::{ArteryAssociation, AssociationState, HandshakeOutlet, HandshakeSettings, OutboundItem},
  timer::{RemoteTimerSignal, SchedulerRemoteTimer},
};
use fraktor_remote_kernel_domain::handshake::HandshakePhase;
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};
use support::{TestNode, TestTime};

const ONCE: TimerKey = TimerKey::HandshakeTimeout;
const REPEATED: TimerKey = TimerKey::HandshakeRetry;

#[derive(Clone, Copy)]
enum Command {
  SingleTimer,
  SingleTimerResubmit,
  CancelTimer,
  RepeatedTimer,
  ZeroInterval,
}

#[derive(Default)]
struct Seen {
  ticks: Vec<TimerKey>,
  refused: Vec<ScheduleError>,
}

/// `TestStage` of the spec: an owner that counts the ticks and schedules from its handler.
struct Stage {
  timers: Option<SchedulerRemoteTimer>,
  resubmits: bool,
  unit: Duration,
  seen: Arc<Mutex<Seen>>,
}

impl Stage {
  fn on_command(&mut self, command: Command) {
    let (unit, timers) = (self.unit, self.timers.as_mut().expect("started"));
    match command {
      | Command::SingleTimer => timers.schedule_once(ONCE, unit * 5),
      | Command::SingleTimerResubmit => {
        self.resubmits = true;
        timers.schedule_once(ONCE, unit * 5);
      },
      | Command::CancelTimer => {
        timers.schedule_once(ONCE, Duration::from_millis(1));
        timers.cancel(ONCE);
        timers.schedule_once(ONCE, unit * 5);
      },
      | Command::RepeatedTimer => timers.schedule_with_fixed_delay(REPEATED, unit),
      | Command::ZeroInterval => timers.schedule_with_fixed_delay(REPEATED, Duration::ZERO),
    }
  }

  fn on_tick(&mut self, key: TimerKey) {
    let count = {
      let mut seen = self.seen.lock().expect("seen");
      seen.ticks.push(key);
      seen.ticks.len()
    };
    let (unit, timers) = (self.unit, self.timers.as_mut().expect("started"));
    if self.resubmits && count == 1 {
      timers.schedule_once(ONCE, unit * 5);
    } else if key == REPEATED && count == 5 {
      timers.cancel(REPEATED);
    }
  }
}

impl Actor for Stage {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.timers = Some(SchedulerRemoteTimer::of(context));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      self.on_command(*command);
    } else if let Some(signal) = message.downcast_ref::<RemoteTimerSignal>() {
      match self.timers.as_mut().expect("started").accept(signal) {
        | Ok(Some(key)) => self.on_tick(key),
        | Ok(None) => {},
        | Err(error) => self.seen.lock().expect("seen").refused.push(error),
      }
    }
    Ok(())
  }
}

fn start(node: &mut TestNode, unit: Duration) -> (ActorRef, Arc<Mutex<Seen>>) {
  let seen = Arc::<Mutex<Seen>>::default();
  let shared = Arc::clone(&seen);
  let props = Props::new(move || Stage { timers: None, resubmits: false, unit, seen: Arc::clone(&shared) });
  (node.system.actor_of(props), seen)
}

/// Sends `command` and returns the times, in units, at which ticks arrive within 25 units.
fn ticks_after(command: Command) -> Vec<u32> {
  const UNIT: Duration = Duration::from_millis(100);
  let mut node = TestNode::driven("timers");
  let (stage, seen) = start(&mut node, UNIT);
  stage.tell(command, stage.no_sender());
  node.system.run_until_idle();
  let mut times = Vec::new();
  for time in 1..=25 {
    let before = seen.lock().expect("seen").ticks.len();
    node.advance(UNIT);
    let after = seen.lock().expect("seen").ticks.len();
    times.extend((before..after).map(|_| time));
  }
  times
}

#[test]
fn receive_single_shot_timer() {
  assert_eq!(ticks_after(Command::SingleTimer), [5]);
}

#[test]
fn resubmit_single_shot_timer() {
  assert_eq!(ticks_after(Command::SingleTimerResubmit), [5, 10]);
}

#[test]
fn correctly_cancel_a_named_timer() {
  assert_eq!(ticks_after(Command::CancelTimer), [5]);
}

#[test]
fn receive_and_cancel_a_repeated_timer() {
  assert_eq!(ticks_after(Command::RepeatedTimer), [1, 2, 3, 4, 5]);
}

/// Nobody drives this system: its scheduler wakes the owner by itself.
#[test]
fn a_repeated_timer_runs_on_threads() {
  let mut node = TestNode::threaded("timers");
  let (stage, seen) = start(&mut node, TestTime::dilated(Duration::from_millis(20)));
  stage.tell(Command::RepeatedTimer, stage.no_sender());
  let limit = Instant::now() + TestTime::dilated(Duration::from_secs(10));
  while seen.lock().expect("seen").ticks.len() < 5 {
    assert!(Instant::now() < limit, "the scheduler delivers the ticks");
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  thread::sleep(TestTime::dilated(Duration::from_millis(100)));
  assert_eq!(seen.lock().expect("seen").ticks, [REPEATED; 5], "the fifth tick cancelled the timer");
  node.system.terminate();
}

#[test]
fn the_owner_learns_of_a_timer_that_the_scheduler_refuses() {
  let mut node = TestNode::driven("timers");
  let (stage, seen) = start(&mut node, Duration::from_millis(100));
  stage.tell(Command::ZeroInterval, stage.no_sender());
  node.system.run_until_idle();
  let seen = seen.lock().expect("seen");
  assert!(matches!(seen.refused[..], [ScheduleError::InvalidPeriod(_)]), "{:?}", seen.refused);
  assert_eq!(seen.ticks, []);
}

struct Outlet(Arc<Mutex<u32>>);

impl HandshakeOutlet<()> for Outlet {
  fn push(&mut self, item: OutboundItem<()>) {
    assert!(matches!(item, OutboundItem::HandshakeReq(_)), "no user message before the handshake");
    *self.0.lock().expect("requests") += 1;
  }
}

struct NoClock;

impl RemoteClockPort for NoClock {
  fn now_nanos(&self) -> u64 {
    0
  }
}

type Lane = ArteryAssociation<(), Outlet, SchedulerRemoteTimer, NoClock>;

/// The owner of a lane whose peer never answers.
struct LaneOwner {
  lane: Option<Lane>,
  requests: Arc<Mutex<u32>>,
  phase: Arc<Mutex<Option<HandshakePhase>>>,
}

impl Actor for LaneOwner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let peer = |name: &str| Address::with_host_port("pekko", name, "127.0.0.1", 25520);
    let settings = HandshakeSettings {
      timeout: Duration::from_millis(3500),
      retry_interval: Duration::from_secs(1),
      inject_interval: Duration::from_secs(1),
      liveness_probe_interval: None,
    };
    let mut lane = Lane::new(
      UniqueAddress::new(peer("a"), 1),
      peer("b"),
      settings,
      AssociationState::new(),
      Outlet(Arc::clone(&self.requests)),
      SchedulerRemoteTimer::of(context),
      NoClock,
    );
    // The first pull asks for a request, the second one is the demand after it.
    lane.pull();
    lane.pull();
    self.lane = Some(lane);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let signal = message.downcast_ref::<RemoteTimerSignal>().expect("only signals");
    let lane = self.lane.as_mut().expect("started");
    lane.receive_timer(signal).expect("the scheduler takes every timer of the lane");
    lane.pull();
    *self.phase.lock().expect("phase") = Some(lane.phase());
    Ok(())
  }
}

/// `Handshake.scala:99` books the timeout and :153 the retry; :213-215 retries, and :216-219 gives up.
#[test]
fn the_scheduler_retries_a_handshake_and_ends_it() {
  let mut node = TestNode::driven("lane");
  let (requests, phase) = (Arc::<Mutex<u32>>::default(), Arc::<Mutex<Option<HandshakePhase>>>::default());
  let shared = (Arc::clone(&requests), Arc::clone(&phase));
  node.system.actor_of(Props::new(move || LaneOwner {
    lane: None,
    requests: Arc::clone(&shared.0),
    phase: Arc::clone(&shared.1),
  }));
  node.system.run_until_idle();
  let mut sent = vec![*requests.lock().expect("requests")];
  for _ in 0..5 {
    node.advance(Duration::from_millis(1010));
    sent.push(*requests.lock().expect("requests"));
  }
  assert_eq!(sent, [1, 2, 3, 4, 4, 4]);
  assert!(phase.lock().expect("phase").is_some_and(|phase| !phase.is_running()));
}
