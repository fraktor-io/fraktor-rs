// SPDX-License-Identifier: Apache-2.0
//! Typed asks on a real `ActorSystem` driven by a fake host whose clock moves
//! only when every pump is done and a timer is the next event (#3109).

#[path = "support/clock.rs"]
mod clock;
mod support;

use std::{sync::Arc, time::Duration};

use clock::{advance_to_next_deadline, take_pump_request};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, DriveControl};
use support::FakeHost;
use wasm_browser_prototype::{
  ask::{AskCounts, AskDemo},
  Driver, Host, HostBoundary, HostWakeSignal,
};

const TIMEOUT: Duration = Duration::from_millis(30);
/// Far beyond the end of every test.
const LONG_TIMEOUT: Duration = Duration::from_secs(60);

struct Fixture {
  host: Arc<FakeHost>,
  signal: Arc<HostWakeSignal>,
  driver: Driver,
  asks: AskDemo,
}

impl Fixture {
  fn new() -> Self {
    let host = Arc::new(FakeHost::default());
    let signal = Arc::new(HostWakeSignal::new(host.clone()));
    let mut system = ActorSystem::new("ask", Arc::new(HostBoundary::new(host.clone(), Arc::clone(&signal))));
    let asks = AskDemo::new(&mut system);
    let control = Arc::new(DriveControl::new(Arc::clone(&signal)));
    let driver = Driver::start(system, control, host.clone());
    let mut fixture = Self { host, signal, driver, asks };
    fixture.pump_until_quiet();
    fixture
  }

  /// Pumps while the module asks for it, and observes the asks after each pump.
  fn pump_until_quiet(&mut self) -> AskCounts {
    for _ in 0..10_000 {
      if !take_pump_request(&self.host) {
        return self.asks.observe(self.host.now());
      }
      assert!(self.driver.pump().is_pending(), "the system terminated");
      self.asks.observe(self.host.now());
    }
    panic!("the system never waits");
  }

  /// Fires the next host timers and pumps; false if no timer is armed.
  fn step(&mut self) -> bool {
    let due = advance_to_next_deadline(&self.host);
    for token in &due {
      assert!(self.host.fire(*token));
      assert!(self.signal.on_timer(*token), "the timer of token {token} had no wait");
    }
    self.pump_until_quiet();
    !due.is_empty()
  }
}

#[test]
fn an_ask_without_a_reply_times_out_at_its_deadline() {
  let mut fixture = Fixture::new();
  let asked_at = fixture.host.now();
  fixture.asks.ask_silent(asked_at, TIMEOUT);
  assert_eq!(fixture.pump_until_quiet(), AskCounts::default(), "the ask completed before time passed");
  while fixture.asks.counts() == AskCounts::default() {
    assert!(fixture.step(), "no host timer is armed for the pending ask");
  }
  assert_eq!(fixture.asks.counts(), AskCounts { timeouts: 1, ..AskCounts::default() });
  let waited = fixture.host.now() - asked_at;
  assert!(waited < TIMEOUT * 2, "the ask timed out after {waited:?}, a full timeout late");
}

#[test]
fn a_reply_completes_the_ask_and_cancels_its_timeout() {
  let mut fixture = Fixture::new();
  let asked_at = fixture.host.now();
  fixture.asks.ask_answering(asked_at, LONG_TIMEOUT);
  let answered = AskCounts { replies: 1, cancelled_timeouts: 1, ..AskCounts::default() };
  assert_eq!(fixture.pump_until_quiet(), answered);
  assert_eq!(fixture.host.now(), asked_at, "the reply needed time to pass");
}

#[test]
fn an_answered_ask_stays_answered_after_its_deadline() {
  let mut fixture = Fixture::new();
  let asked_at = fixture.host.now();
  fixture.asks.ask_answering(asked_at, TIMEOUT);
  // The silent ask keeps the clock moving past the deadline of the other one.
  fixture.asks.ask_silent(asked_at, TIMEOUT * 2);
  fixture.pump_until_quiet();
  while fixture.asks.counts().timeouts == 0 {
    assert!(fixture.step(), "no host timer is armed for the pending ask");
  }
  assert!(fixture.host.now() - asked_at > TIMEOUT);
  let counts = AskCounts { replies: 1, cancelled_timeouts: 1, timeouts: 1, ..AskCounts::default() };
  assert_eq!(fixture.asks.counts(), counts);
}

#[test]
fn a_pending_ask_keeps_a_host_timer_armed() {
  let mut fixture = Fixture::new();
  let asked_at = fixture.host.now();
  fixture.asks.ask_silent(asked_at, LONG_TIMEOUT);
  fixture.pump_until_quiet();
  while fixture.host.now() - asked_at < TIMEOUT {
    assert!(fixture.step(), "no host timer is armed for the pending ask");
  }
  assert!(!fixture.host.armed().is_empty());
  assert_eq!(fixture.asks.counts(), AskCounts::default());
}
