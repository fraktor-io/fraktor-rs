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

use core::num::NonZeroU32;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Info, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{DeadLetterJob, DeadLetterTrampoline};

use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const MAX_JOBS: usize = 64;

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn sink_props() -> Props {
  Props::new(|| Sink)
}

struct BudgetedState {
  running: bool,
  queue: VecDeque<DeadLetterJob>,
}

struct BudgetedTrampoline {
  max_jobs: usize,
  state: Mutex<BudgetedState>,
  executed: AtomicUsize,
  exceeded: AtomicBool,
}

impl BudgetedTrampoline {
  fn new(max_jobs: usize) -> Arc<Self> {
    Arc::new(Self {
      max_jobs,
      state: Mutex::new(BudgetedState { running: false, queue: VecDeque::new() }),
      executed: AtomicUsize::new(0),
      exceeded: AtomicBool::new(false),
    })
  }

  fn exceeded(&self) -> bool {
    self.exceeded.load(Ordering::SeqCst)
  }

  fn executed(&self) -> usize {
    self.executed.load(Ordering::SeqCst)
  }
}

struct BudgetedGuard<'a> {
  state: &'a Mutex<BudgetedState>,
  armed: bool,
}

impl Drop for BudgetedGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let queued = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.running = false;
      mem::take(&mut state.queue)
    };
    drop(queued);
  }
}

impl DeadLetterTrampoline for BudgetedTrampoline {
  fn run(&self, job: DeadLetterJob) {
    {
      let mut state = self.state.lock().unwrap();
      if state.running {
        state.queue.push_back(job);
        return;
      }
      state.running = true;
    }
    let mut guard = BudgetedGuard { state: &self.state, armed: true };
    let mut run_count = 1usize;
    self.executed.fetch_add(1, Ordering::SeqCst);
    job();
    loop {
      let next = {
        let mut state = self.state.lock().unwrap();
        match state.queue.pop_front() {
          | Some(next) if run_count >= self.max_jobs => {
            self.exceeded.store(true, Ordering::SeqCst);
            let mut drained = mem::take(&mut state.queue);
            drained.push_front(next);
            state.running = false;
            drop(state);
            drop(drained);
            None
          },
          | Some(next) => Some(next),
          | None => {
            state.running = false;
            None
          },
        }
      };
      match next {
        | Some(next) => {
          run_count += 1;
          self.executed.fetch_add(1, Ordering::SeqCst);
          next();
        },
        | None => break,
      }
    }
    guard.armed = false;
    drop(guard);
  }
}

fn system_with_limit(name: &str, limit: DeadLetterLogLimit) -> (ActorSystem, Arc<BudgetedTrampoline>) {
  let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(limit, None));
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let trampoline = BudgetedTrampoline::new(MAX_JOBS);
  system.set_dead_letter_trampoline(trampoline.clone());
  (system, trampoline)
}

#[test]
fn unlimited_stopped_info_subscriber_before_unsubscriber_notice_does_not_cycle() {
  let (mut system, trampoline) = system_with_limit("UnlimitedPathADebugOff", DeadLetterLogLimit::Unlimited);
  let target = system.actor_of(sink_props());
  system.stop(&target);
  system.run_until_idle();

  let stream = system.event_stream();
  assert!(stream.subscribe(Some(target.clone()), EventClass::of::<Info>()));

  target.tell("trigger", system.dead_letters());
  system.run_until_idle();

  assert!(
    !trampoline.exceeded(),
    "dead letter trampoline exceeded budget of {MAX_JOBS} jobs (executed {}): Unlimited Info cycle detected",
    trampoline.executed()
  );
  assert!(
    stream.subscribe(Some(target), EventClass::of::<Info>()),
    "stopped Info subscriber must be unsubscribed after convergence"
  );
}

#[test]
fn unlimited_stopped_info_subscriber_with_debug_stream_does_not_cycle() {
  let (mut system, trampoline) = system_with_limit("UnlimitedPathADebugOn", DeadLetterLogLimit::Unlimited);
  let debug_stream = EventStream::new(system.downgrade(), true);
  debug_stream.start_unsubscriber();

  let target = system.actor_of(sink_props());
  system.stop(&target);
  system.run_until_idle();

  let system_stream = system.event_stream();
  assert!(debug_stream.subscribe(Some(target.clone()), EventClass::of::<Debug>()));
  assert!(system_stream.subscribe(Some(target.clone()), EventClass::of::<Info>()));

  target.tell("trigger", system.dead_letters());
  system.run_until_idle();

  assert!(
    !trampoline.exceeded(),
    "dead letter trampoline exceeded budget of {MAX_JOBS} jobs (executed {}): Unlimited Info cycle detected with debug unsubscriber",
    trampoline.executed()
  );
  assert!(
    debug_stream.subscribe(Some(target.clone()), EventClass::of::<Debug>()),
    "stopped Debug subscriber must be unsubscribed by EventStreamUnsubscriber after convergence"
  );
  assert!(
    system_stream.subscribe(Some(target), EventClass::of::<Info>()),
    "stopped Info subscriber must be unsubscribed after convergence"
  );
}

#[test]
fn unlimited_debug_unsubscriber_termination_with_info_subscriber_does_not_cycle() {
  let (mut system, trampoline) = system_with_limit("UnlimitedPathB", DeadLetterLogLimit::Unlimited);
  let debug_stream = EventStream::new(system.downgrade(), true);
  debug_stream.start_unsubscriber();

  let target = system.actor_of(sink_props());
  let system_stream = system.event_stream();
  assert!(debug_stream.subscribe(Some(target.clone()), EventClass::of::<Debug>()));
  assert!(system_stream.subscribe(Some(target.clone()), EventClass::of::<Info>()));
  system.run_until_idle();

  assert!(!trampoline.exceeded(), "unexpected trampoline budget overflow during watch setup");

  system.stop(&target);
  system.run_until_idle();

  assert!(
    !trampoline.exceeded(),
    "dead letter trampoline exceeded budget of {MAX_JOBS} jobs (executed {}): Unlimited cycle detected from debug unsubscriber termination",
    trampoline.executed()
  );
  assert!(
    debug_stream.subscribe(Some(target.clone()), EventClass::of::<Debug>()),
    "terminated subscriber must be unsubscribed from debug stream"
  );
  assert!(
    system_stream.subscribe(Some(target), EventClass::of::<Info>()),
    "terminated subscriber must be unsubscribed from system stream"
  );
}

#[test]
fn count_limit_with_stopped_info_subscriber_converges_within_budget() {
  let limit = DeadLetterLogLimit::Count(NonZeroU32::new(2).unwrap());
  let (mut system, trampoline) = system_with_limit("CountLimitGuard", limit);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let logs = seen.clone();
  let observer = system.function_ref("info-observer", move |_: Option<&ActorRef>, message: Message| {
    logs
      .lock()
      .unwrap()
      .push(message.downcast_ref::<Info>().unwrap().message().expect("the event carries a message").to_string());
  });
  let stream = system.event_stream();
  assert!(stream.subscribe(Some(observer), EventClass::of::<Info>()));

  let target = system.actor_of(sink_props());
  system.stop(&target);
  system.run_until_idle();

  assert!(stream.subscribe(Some(target.clone()), EventClass::of::<Info>()));

  for payload in ["trigger-1", "trigger-2", "trigger-3"] {
    target.tell(payload, system.dead_letters());
  }
  system.run_until_idle();

  assert!(
    !trampoline.exceeded(),
    "Count(2) must converge within budget of {MAX_JOBS} jobs (executed {})",
    trampoline.executed()
  );
  let logged = seen.lock().unwrap().len();
  assert_eq!(logged, 2, "Count(2) must stop logging after two dead letters");
  assert!(
    stream.subscribe(Some(target), EventClass::of::<Info>()),
    "stopped Info subscriber must be unsubscribed once idle"
  );
}

#[test]
fn unlimited_delivers_dead_letter_info_to_live_subscriber() {
  let (mut system, trampoline) = system_with_limit("UnlimitedLiveSubscriber", DeadLetterLogLimit::Unlimited);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let logs = seen.clone();
  let observer = system.function_ref("live-info", move |_: Option<&ActorRef>, message: Message| {
    logs
      .lock()
      .unwrap()
      .push(message.downcast_ref::<Info>().unwrap().message().expect("the event carries a message").to_string());
  });
  let stream = system.event_stream();
  assert!(stream.subscribe(Some(observer), EventClass::of::<Info>()));

  let target = system.actor_of(sink_props());
  system.stop(&target);
  system.run_until_idle();

  for payload in ["one", "two", "three"] {
    target.tell(payload, system.dead_letters());
  }
  system.run_until_idle();

  assert!(
    !trampoline.exceeded(),
    "live Info subscriber must not exceed trampoline budget (executed {})",
    trampoline.executed()
  );
  let recorded = seen.lock().unwrap().clone();
  assert_eq!(recorded.len(), 3, "live Info subscriber must receive all Unlimited dead letter Info events");
  assert!(recorded[0].contains("[1] dead letters encountered."));
  assert!(recorded[1].contains("[2] dead letters encountered."));
  assert!(recorded[2].contains("[3] dead letters encountered."));
}
