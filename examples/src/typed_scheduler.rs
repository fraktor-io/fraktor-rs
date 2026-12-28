// SPDX-License-Identifier: Apache-2.0

//! Shared behaviors and deterministic clock helpers for the typed scheduler example.

mod manual_clock;
mod tick_command;

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};

pub use manual_clock::ManualClock;
pub use tick_command::TickCommand;

/// Scheduler tick resolution used by the deterministic scheduler example.
pub const TICK_STEP: Duration = Duration::from_millis(10);

/// Records a timestamped event line using `clock`.
pub fn record_at(log: &Arc<Mutex<Vec<String>>>, clock: &ManualClock, event: impl Into<String>) {
  if let Ok(mut entries) = log.lock() {
    entries.push(format!("t={}ms: {}", clock.now_millis(), event.into()));
  }
}

/// Typed actor that records received labels and schedules one-off self messages.
pub fn tick_actor(clock: Arc<ManualClock>, log: Arc<Mutex<Vec<String>>>) -> Behavior<TickCommand> {
  Behaviors::receive(move |ctx, command| {
    match command {
      | TickCommand::Label(label) => {
        record_at(&log, &clock, format!("received {label}"));
      },
      | TickCommand::ScheduleSelfOnce { delay, label } => {
        let target = ctx.self_ref();
        let _scheduled = ctx.schedule_once(delay, &target, TickCommand::Label(label));
      },
    }
    Behaviors::same()
  })
}

/// Advances `clock` in `TICK_STEP` increments for `total`, driving `system` after each step.
pub fn drive_for<T: Send + 'static>(system: &mut ActorSystem<T>, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK_STEP);
    clock.advance(delta);
    remaining -= delta;
    system.run_until_idle();
  }
}
