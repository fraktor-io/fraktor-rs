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

//! Drives a real classic `ActorSystem` through `Driver`, `HostBoundary`,
//! `HostWakeSignal` and `HostTaskSpawner` on a fake host whose clock moves
//! only when every pump is done and a timer is the next event.

mod clock;
mod support;

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_adaptor_wasm::{Driver, Host, HostBoundary, HostWakeSignal, WasmExecutionHost};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, DriveControl},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_port::{define_execution_host, timed_wait::CannotBlock, ExecutionHost, PanicPayload, WakeSignal};
use support::FakeHost;

struct TestExecutionHost;

impl ExecutionHost for TestExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    WasmExecutionHost.catch(body)
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    WasmExecutionHost.resume(payload)
  }

  fn context_id(&self) -> Option<usize> {
    WasmExecutionHost.context_id()
  }

  fn random_u64(&self) -> u64 {
    WasmExecutionHost.random_u64()
  }
}

define_execution_host!(TestExecutionHost);

const DELAY: Duration = Duration::from_millis(30);

struct Fixture {
  host: Arc<FakeHost>,
  signal: Arc<HostWakeSignal>,
  control: Arc<DriveControl<HostWakeSignal>>,
  system: ActorSystem,
}

fn fixture() -> Fixture {
  let host = Arc::new(FakeHost::default());
  let signal = Arc::new(HostWakeSignal::new(host.clone()));
  let system = ActorSystem::new("host-driver", Arc::new(HostBoundary::new(host.clone(), Arc::clone(&signal))));
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));
  Fixture { host, signal, control, system }
}

/// Plays the host's event loop until the system terminates: pumps while
/// pumps are requested, otherwise fires the next timer. Calls `after_pump`
/// after every pump and returns how many pumps ran.
fn run_host(fixture: Fixture, mut after_pump: impl FnMut()) -> usize {
  let Fixture { host, signal, control, system } = fixture;
  let mut driver = Driver::start(system, control, host.clone());
  let mut pumps = 0;
  for _ in 0..10_000 {
    if clock::take_pump_request(&host) {
      pumps += 1;
      let polled = driver.pump();
      after_pump();
      if polled.is_ready() {
        assert_eq!(host.armed(), Vec::<u32>::new(), "a timer outlived the system");
        return pumps;
      }
      continue;
    }
    let due = clock::advance_to_next_deadline(&host);
    assert!(!due.is_empty(), "the driver waits with no pump requested and no timer armed");
    for token in due {
      assert!(host.fire(token));
      assert!(signal.on_timer(token), "the timer of token {token} had no wait");
    }
  }
  panic!("the system did not terminate");
}

struct Start;

struct Tick {
  number: u32,
  armed_at: Duration,
}

struct Ticker {
  host: Arc<FakeHost>,
  elapsed: Arc<Mutex<Vec<(u32, Duration)>>>,
  control: Arc<DriveControl<HostWakeSignal>>,
}

impl Ticker {
  fn arm(&self, context: &mut ActorContext<'_>, number: u32) {
    let tick = Tick { number, armed_at: self.host.now() };
    context.timers().start_single_timer("tick", Message::new(tick), DELAY).expect("the scheduler takes the timer");
  }
}

impl Actor for Ticker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Start>().is_some() {
      self.arm(context, 1);
    } else if let Some(tick) = message.downcast_ref::<Tick>() {
      self.elapsed.lock().unwrap().push((tick.number, self.host.now() - tick.armed_at));
      if tick.number < 3 {
        self.arm(context, tick.number + 1);
      } else {
        self.control.request_shutdown();
      }
    }
    Ok(())
  }
}

#[test]
fn a_timed_wait_is_refused_on_the_only_context() {
  let signal = HostWakeSignal::new(Arc::new(FakeHost::default()));
  signal.notify();

  assert_eq!(signal.wait_timeout(Duration::MAX), Err(CannotBlock));
  assert!(signal.wait(Duration::ZERO), "the refused wait leaves the signal raised");
  assert!(WasmExecutionHost.new_wait_signal().is_none(), "the host offers no signal to block on");
}

#[test]
fn each_timer_is_delivered_once_and_never_before_its_delay() {
  let mut fixture = fixture();
  let elapsed = Arc::new(Mutex::new(Vec::new()));
  let (host, actor_elapsed, control) = (fixture.host.clone(), Arc::clone(&elapsed), Arc::clone(&fixture.control));
  let ticker = fixture.system.actor_of(Props::new(move || Ticker {
    host: host.clone(),
    elapsed: Arc::clone(&actor_elapsed),
    control: Arc::clone(&control),
  }));
  ticker.tell(Start, fixture.system.dead_letters());
  run_host(fixture, || {});
  let elapsed = elapsed.lock().unwrap();
  assert_eq!(elapsed.iter().map(|(number, _)| *number).collect::<Vec<_>>(), [1, 2, 3]);
  for (number, waited) in elapsed.iter() {
    assert!(*waited >= DELAY, "tick {number} came after {waited:?}, before its delay");
    assert!(*waited < DELAY * 2, "tick {number} came after {waited:?}, a full delay late");
  }
}

struct Counter {
  handled: Arc<Mutex<u32>>,
  control: Arc<DriveControl<HostWakeSignal>>,
}

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<u32>().is_some() {
      let mut handled = self.handled.lock().unwrap();
      *handled += 1;
      if *handled == 5 {
        self.control.request_shutdown();
      }
    }
    Ok(())
  }
}

#[test]
fn each_pump_delivers_at_most_one_message_and_returns_to_the_host() {
  let mut fixture = fixture();
  let handled = Arc::new(Mutex::new(0));
  let (actor_handled, control) = (Arc::clone(&handled), Arc::clone(&fixture.control));
  let counter = fixture
    .system
    .actor_of(Props::new(move || Counter { handled: Arc::clone(&actor_handled), control: Arc::clone(&control) }));
  for number in 0..5_u32 {
    counter.tell(number, fixture.system.dead_letters());
  }
  let mut seen = vec![0];
  let pumps = run_host(fixture, || seen.push(*handled.lock().unwrap()));
  assert_eq!(*handled.lock().unwrap(), 5);
  assert!(seen.windows(2).all(|pair| pair[1] - pair[0] <= 1), "a pump delivered several messages: {seen:?}");
  assert!(pumps > 5, "{pumps} pumps for five messages");
}
