// SPDX-License-Identifier: Apache-2.0

//! Minimal `no_std` + `alloc` actor example targeting `thumbv7em-none-eabihf`.
//!
//! No Pekko counterpart (fraktor extension).
//!
//! Teaches:
//! - Implementing `fraktor_actor_port::{Clock, Transport, WakeSignal}` without `std`, in the
//!   smallest shape a single-threaded loop needs. `NoStdWakeSignal::wait` returns at once instead
//!   of waiting up to `max` as the port's contract asks; its doc comment says why and what a port
//!   on real hardware does instead
//! - Wiring a `no_std` `ShardBoundary` into `fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem`
//! - Driving an actor in a single-threaded manual loop without blocking OS primitives
//!
//! Build for embedded Cortex-M4F:
//! `cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf`
//!
//! Run on host via tests:
//! `cargo test -p fraktor-examples --test no_std_minimal_test`

mod no_std_boundary;
mod no_std_clock;
mod no_std_transport;
mod no_std_wake_signal;

use alloc::{boxed::Box, format, string::String, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::Message,
  sync::Arc,
};
use fraktor_actor_port::Clock;
use spin::Mutex;

pub use no_std_boundary::NoStdBoundary;
pub use no_std_clock::NoStdClock;
pub use no_std_transport::NoStdTransport;
pub use no_std_wake_signal::NoStdWakeSignal;

struct SensorActor {
  clock: NoStdClock,
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for SensorActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(reading) = message.downcast_ref::<u32>() {
      let elapsed_ms = self.clock.monotonic().as_millis();
      self.log.lock().push(format!("t={elapsed_ms}ms reading={reading}"));
    }
    Ok(())
  }
}

/// Runs a deterministic `no_std` actor loop and returns the recorded lines.
#[must_use]
pub fn run_no_std_demo() -> Vec<String> {
  let clock = NoStdClock::new();
  let clock_port: Arc<dyn Clock> = Arc::from(Box::new(clock.clone()) as Box<dyn Clock>);
  let boundary: Arc<dyn ShardBoundary> = Arc::from(Box::new(NoStdBoundary::new()) as Box<dyn ShardBoundary>);
  let log = Arc::new(Mutex::new(Vec::new()));

  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock_port));
  let mut system = ActorSystem::with_setup("no-std-minimal", boundary, setup);

  let actor_clock = clock.clone();
  let actor_log = Arc::clone(&log);
  let sensor =
    system.actor_of(Props::new(move || SensorActor { clock: actor_clock.clone(), log: Arc::clone(&actor_log) }));

  sensor.tell(42_u32, system.dead_letters());
  system.run_until_idle();

  clock.advance(Duration::from_millis(25));
  sensor.tell(99_u32, system.dead_letters());
  system.run_until_idle();

  let terminated = system.terminate();
  system.run_until_idle();
  let mut lines = log.lock().clone();
  lines.push(format!("terminated={}", terminated.is_completed()));
  lines
}
