// SPDX-License-Identifier: Apache-2.0
//! Drives a real classic `ActorSystem` through `Driver`, `HostBoundary`,
//! `HostWakeSignal` and `HostTaskSpawner` on a fake host whose clock moves
//! only when every pump is done and a timer is the next event.
mod support;

use std::{
  sync::{atomic::Ordering, Arc, Mutex},
  task::Poll,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, DriveControl},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use support::FakeHost;
use wasm_browser_prototype::{Driver, Host, HostBoundary, HostWakeSignal};

const DELAY: Duration = Duration::from_millis(30);

/// Moves the host's clock to the earliest deadline and returns the tokens due then.
fn advance_to_next_deadline(host: &FakeHost) -> Vec<u32> {
  let armed = host.armed.lock().unwrap();
  let Some(deadline) = armed.values().min().copied() else { return Vec::new() };
  let mut now = host.now.lock().unwrap();
  *now = (*now).max(deadline);
  armed.iter().filter(|(_, due)| **due <= *now).map(|(token, _)| *token).collect()
}

struct Fixture {
  host:    Arc<FakeHost>,
  signal:  Arc<HostWakeSignal>,
  control: Arc<DriveControl<HostWakeSignal>>,
  system:  ActorSystem,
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
    if host.pumps.swap(0, Ordering::AcqRel) > 0 {
      pumps += 1;
      let polled = driver.pump();
      after_pump();
      if let Poll::Ready(outcome) = polled {
        assert!(outcome.is_ok(), "the system failed: {outcome:?}");
        assert_eq!(host.armed(), Vec::<u32>::new(), "a timer outlived the system");
        return pumps;
      }
      continue;
    }
    let due = advance_to_next_deadline(&host);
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
  number:   u32,
  armed_at: Duration,
}

struct Ticker {
  host:    Arc<FakeHost>,
  elapsed: Arc<Mutex<Vec<(u32, Duration)>>>,
  control: Arc<DriveControl<HostWakeSignal>>,
}

impl Ticker {
  fn arm(&self, context: &mut ActorContext<'_>, number: u32) {
    let tick = Tick { number, armed_at: self.host.now() };
    context.timers().start_single_timer("tick", Message::new(tick), DELAY);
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
fn each_timer_is_delivered_once_and_never_before_its_delay() {
  let mut fixture = fixture();
  let elapsed = Arc::new(Mutex::new(Vec::new()));
  let (host, actor_elapsed, control) = (fixture.host.clone(), Arc::clone(&elapsed), Arc::clone(&fixture.control));
  let ticker = fixture.system.actor_of(Props::new(move || Ticker {
    host:    host.clone(),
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
