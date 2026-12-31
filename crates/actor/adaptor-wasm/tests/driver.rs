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

//! Drives a real classic `ActorSystem` through `WasmRuntimeSetup` and
//! `WasmPump` on a fake host whose clock moves only when every pump is done
//! and a timer is the next event.

mod clock;
mod support;

use std::{
  sync::{Arc, Mutex},
  task::Poll,
  time::Duration,
};

use fraktor_actor_adaptor_wasm::{Host, HostBoundary, HostWakeSignal, WasmExecutionHost, WasmPump, WasmRuntimeSetup};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    supervision::ActorError,
    system_driver::{DriveEnd, DriverAttachError},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_port::{define_execution_host, timed_wait::CannotBlock, ExecutionHost, PanicPayload, WakeSignal};
use support::FakeHost;

struct TestExecutionHost;

impl ExecutionHost for TestExecutionHost {
  fn caller_may_block(&self) -> Option<bool> {
    WasmExecutionHost.caller_may_block()
  }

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
  system: ActorSystem,
}

fn fixture() -> Fixture {
  let host = Arc::new(FakeHost::default());
  let system =
    ActorSystem::create_with_setup("host-driver", WasmRuntimeSetup::new(host.clone())).expect("wasm system starts");
  Fixture { host, system }
}

/// Plays the host's event loop until the system terminates: pumps while
/// pumps are requested, otherwise fires the next timer. Calls `after_pump`
/// after every pump and returns how many pumps ran.
fn run_host(fixture: Fixture, mut after_pump: impl FnMut()) -> usize {
  let Fixture { host, system } = fixture;
  let mut pump = WasmPump::attach(&system).expect("attach wasm pump");
  let mut pumps = 0;
  for _ in 0..10_000 {
    if clock::take_pump_request(&host) {
      pumps += 1;
      let polled = pump.pump();
      after_pump();
      if let Poll::Ready(end) = polled {
        assert!(matches!(end, DriveEnd::Terminated(_)), "expected normal termination, got {end:?}");
        assert_eq!(host.armed(), Vec::<u32>::new(), "a timer outlived the system");
        assert!(!clock::take_pump_request(&host), "a pump request outlived the terminated system");
        return pumps;
      }
      continue;
    }
    let due = clock::advance_to_next_deadline(&host);
    assert!(!due.is_empty(), "the pump waits with no pump requested and no timer armed");
    for token in due {
      assert!(host.fire(token));
      assert!(pump.on_timer(token), "the timer of token {token} had no wait");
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
        drop(context.system().terminate());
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
  assert_eq!(WasmExecutionHost.caller_may_block(), Some(false));
}

#[test]
fn wasm_pump_attach_rejects_wrong_runtime_and_second_driver() {
  let host = Arc::new(FakeHost::default());
  let signal = Arc::new(HostWakeSignal::new(host.clone()));
  let manual_system = ActorSystem::new("wasm-wrong-runtime", Arc::new(HostBoundary::new(host, signal)));
  assert_eq!(
    WasmPump::attach(&manual_system).expect_err("manual boundary has no WasmRuntimeSetup"),
    DriverAttachError::WrongSetup("WasmRuntimeSetup")
  );

  let fixture = fixture();
  let _pump = WasmPump::attach(&fixture.system).expect("first pump attaches");
  assert_eq!(WasmPump::attach(&fixture.system).expect_err("second pump refused"), DriverAttachError::AlreadyAttached);
}

#[test]
fn each_timer_is_delivered_once_and_never_before_its_delay() {
  let mut fixture = fixture();
  let elapsed = Arc::new(Mutex::new(Vec::new()));
  let (host, actor_elapsed) = (fixture.host.clone(), Arc::clone(&elapsed));
  let ticker =
    fixture.system.actor_of(Props::new(move || Ticker { host: host.clone(), elapsed: Arc::clone(&actor_elapsed) }));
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
}

impl Actor for Counter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<u32>().is_some() {
      let mut handled = self.handled.lock().unwrap();
      *handled += 1;
      if *handled == 5 {
        drop(context.system().terminate());
      }
    }
    Ok(())
  }
}

#[test]
fn each_pump_delivers_at_most_one_message_and_returns_to_the_host() {
  let mut fixture = fixture();
  let handled = Arc::new(Mutex::new(0));
  let actor_handled = Arc::clone(&handled);
  let counter = fixture.system.actor_of(Props::new(move || Counter { handled: Arc::clone(&actor_handled) }));
  for number in 0..5_u32 {
    counter.tell(number, fixture.system.dead_letters());
  }
  let mut seen = vec![0];
  let pumps = run_host(fixture, || seen.push(*handled.lock().unwrap()));
  assert_eq!(*handled.lock().unwrap(), 5);
  assert!(seen.windows(2).all(|pair| pair[1] - pair[0] <= 1), "a pump delivered several messages: {seen:?}");
  assert!(pumps > 5, "{pumps} pumps for five messages");
}

#[test]
fn reused_and_cloned_wasm_runtime_setup_allocates_disjoint_timer_tokens() {
  let host = Arc::new(FakeHost::default());
  let setup = WasmRuntimeSetup::new(host.clone());
  let mut system_one = ActorSystem::create_with_setup("wasm-shared-1", setup.clone()).expect("first system starts");
  let mut system_two = ActorSystem::create_with_setup("wasm-shared-2", setup).expect("second system starts");

  let elapsed_one = Arc::new(Mutex::new(Vec::new()));
  let elapsed_two = Arc::new(Mutex::new(Vec::new()));
  let (h1, e1) = (host.clone(), Arc::clone(&elapsed_one));
  let (h2, e2) = (host.clone(), Arc::clone(&elapsed_two));
  let ticker_one = system_one.actor_of(Props::new(move || Ticker { host: h1.clone(), elapsed: Arc::clone(&e1) }));
  let ticker_two = system_two.actor_of(Props::new(move || Ticker { host: h2.clone(), elapsed: Arc::clone(&e2) }));
  ticker_one.tell(Start, system_one.dead_letters());
  ticker_two.tell(Start, system_two.dead_letters());

  let mut pump_one = WasmPump::attach(&system_one).expect("attach first pump");
  let mut pump_two = WasmPump::attach(&system_two).expect("attach second pump");

  // Pump both systems until both arm timed waits concurrently on the shared host.
  for _ in 0..1_000 {
    let _ = clock::take_pump_request(&host);
    assert!(pump_one.pump().is_pending(), "first system stays active while timer is pending");
    assert!(pump_two.pump().is_pending(), "second system stays active while timer is pending");
    if host.armed().len() == 2 && !clock::take_pump_request(&host) {
      break;
    }
  }
  let armed_both = host.armed();
  assert_eq!(armed_both.len(), 2, "both pumps must arm distinct concurrent timers on the shared host");
  assert_ne!(armed_both[0], armed_both[1], "timer tokens must be unique across systems sharing a host");

  // Waking only the second pump must cancel only its timer, leaving the first timer armed.
  pump_two.wake_signal().notify();
  assert!(pump_two.pump().is_pending());
  let armed_after_wake = host.armed();
  assert_eq!(armed_after_wake.len(), 2, "second pump re-arms with a fresh token while first timer stays intact");
  assert!(armed_after_wake.contains(&armed_both[0]), "first system's armed timer must not be cancelled");
  assert!(!armed_after_wake.contains(&armed_both[1]), "second system's cancelled timer must be replaced");

  // Drive both systems to completion on the shared host event loop.
  let mut done_one = false;
  let mut done_two = false;
  for _ in 0..20_000 {
    if clock::take_pump_request(&host) {
      if !done_one && matches!(pump_one.pump(), Poll::Ready(DriveEnd::Terminated(_))) {
        done_one = true;
      }
      if !done_two && matches!(pump_two.pump(), Poll::Ready(DriveEnd::Terminated(_))) {
        done_two = true;
      }
      if done_one && done_two {
        break;
      }
      continue;
    }
    let due = clock::advance_to_next_deadline(&host);
    assert!(!due.is_empty(), "shared host stalled with no pending pumps or timers");
    for token in due {
      assert!(host.fire(token));
      let matched_one = !done_one && pump_one.on_timer(token);
      let matched_two = !done_two && pump_two.on_timer(token);
      assert!(matched_one ^ matched_two, "token {token} must belong to exactly one system");
    }
  }
  assert!(done_one && done_two, "both systems must terminate cleanly");
  assert_eq!(host.armed(), Vec::<u32>::new(), "no timers remain armed after both systems terminate");
  assert_eq!(elapsed_one.lock().unwrap().iter().map(|(n, _)| *n).collect::<Vec<_>>(), [1, 2, 3]);
  assert_eq!(elapsed_two.lock().unwrap().iter().map(|(n, _)| *n).collect::<Vec<_>>(), [1, 2, 3]);
}

#[test]
fn independently_constructed_wasm_runtime_setups_allocate_disjoint_timer_tokens() {
  let host = Arc::new(FakeHost::default());
  let mut system_one =
    ActorSystem::create_with_setup("wasm-indep-1", WasmRuntimeSetup::new(host.clone())).expect("first system starts");
  let mut system_two =
    ActorSystem::create_with_setup("wasm-indep-2", WasmRuntimeSetup::new(host.clone())).expect("second system starts");

  let elapsed_one = Arc::new(Mutex::new(Vec::new()));
  let elapsed_two = Arc::new(Mutex::new(Vec::new()));
  let (h1, e1) = (host.clone(), Arc::clone(&elapsed_one));
  let (h2, e2) = (host.clone(), Arc::clone(&elapsed_two));
  let ticker_one = system_one.actor_of(Props::new(move || Ticker { host: h1.clone(), elapsed: Arc::clone(&e1) }));
  let ticker_two = system_two.actor_of(Props::new(move || Ticker { host: h2.clone(), elapsed: Arc::clone(&e2) }));
  ticker_one.tell(Start, system_one.dead_letters());
  ticker_two.tell(Start, system_two.dead_letters());

  let mut pump_one = WasmPump::attach(&system_one).expect("attach first pump");
  let mut pump_two = WasmPump::attach(&system_two).expect("attach second pump");

  for _ in 0..1_000 {
    let _ = clock::take_pump_request(&host);
    assert!(pump_one.pump().is_pending());
    assert!(pump_two.pump().is_pending());
    if host.armed().len() == 2 && !clock::take_pump_request(&host) {
      break;
    }
  }
  let armed = host.armed();
  assert_eq!(armed.len(), 2, "independent setups sharing one host must arm distinct concurrent timers");
  assert_ne!(armed[0], armed[1], "independent setups must not collide on timer tokens");

  let mut done_one = false;
  let mut done_two = false;
  for _ in 0..20_000 {
    if clock::take_pump_request(&host) {
      if !done_one && matches!(pump_one.pump(), Poll::Ready(DriveEnd::Terminated(_))) {
        done_one = true;
      }
      if !done_two && matches!(pump_two.pump(), Poll::Ready(DriveEnd::Terminated(_))) {
        done_two = true;
      }
      if done_one && done_two {
        break;
      }
      continue;
    }
    let due = clock::advance_to_next_deadline(&host);
    assert!(!due.is_empty(), "shared host stalled with no pending pumps or timers");
    for token in due {
      assert!(host.fire(token));
      let matched_one = !done_one && pump_one.on_timer(token);
      let matched_two = !done_two && pump_two.on_timer(token);
      assert!(matched_one ^ matched_two, "token {token} must belong to exactly one system");
    }
  }
  assert!(done_one && done_two);
  assert_eq!(host.armed(), Vec::<u32>::new());
  assert_eq!(elapsed_one.lock().unwrap().iter().map(|(n, _)| *n).collect::<Vec<_>>(), [1, 2, 3]);
  assert_eq!(elapsed_two.lock().unwrap().iter().map(|(n, _)| *n).collect::<Vec<_>>(), [1, 2, 3]);
}
