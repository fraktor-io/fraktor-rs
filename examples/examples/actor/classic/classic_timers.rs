// SPDX-License-Identifier: Apache-2.0

//! Classic actor `Timers` (`TimerScheduler`) example.
//!
//! Teaches:
//! - Starting a single-shot self-timer with `ActorContext::timers().start_single_timer`
//! - Replacing an active timer by reusing its key before the previous timer fires
//! - Transitioning from a single-shot tick to a fixed-delay repeating timer
//! - Cancelling a repeating timer with `cancel` and checking `is_timer_active`
//! - Driving time deterministically via a manual `Clock` and `ClockSetup`
//!
//! Pekko v2.0.0 reference:
//! - `docs/src/test/scala/docs/actor/TimerDocSpec.scala` (`#timers`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_timers`

use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;

use fraktor_examples::run_example;
const TICK_KEY: &str = "tick-key";
const REPLACE_KEY: &str = "replace-key";
const TICK_STEP: Duration = Duration::from_millis(10);

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
  }

  fn now_millis(&self) -> u128 {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire)).as_millis()
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

#[derive(Clone, Copy, Debug)]
enum TimerMessage {
  FirstTick,
  Tick,
  Superseded,
  Replaced,
  ReplaceKey,
}

struct TimerActor {
  clock: Arc<ManualClock>,
  log: Arc<Mutex<Vec<String>>>,
  tick_count: u32,
}

impl TimerActor {
  fn record(&self, event: String) {
    if let Ok(mut entries) = self.log.lock() {
      entries.push(format!("t={}ms: {event}", self.clock.now_millis()));
    }
  }
}

impl Actor for TimerActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.timers().start_single_timer(TICK_KEY, Message::new(TimerMessage::FirstTick), Duration::from_millis(500))?;
    ctx.timers().start_single_timer(REPLACE_KEY, Message::new(TimerMessage::Superseded), Duration::from_millis(300))?;
    self.record("pre_start scheduled FirstTick (500ms) and Superseded (300ms)".to_string());
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(msg) = message.downcast_ref::<TimerMessage>() else {
      return Ok(());
    };
    match msg {
      | TimerMessage::ReplaceKey => {
        ctx.timers().start_single_timer(
          REPLACE_KEY,
          Message::new(TimerMessage::Replaced),
          Duration::from_millis(200),
        )?;
        let active = ctx.timers().is_timer_active(REPLACE_KEY);
        self.record(format!("replaced timer key={REPLACE_KEY} active={active}"));
      },
      | TimerMessage::Superseded => {
        self.record("unexpected Superseded tick".to_string());
      },
      | TimerMessage::Replaced => {
        self.record("received Replaced (prior timer for key was superseded)".to_string());
      },
      | TimerMessage::FirstTick => {
        ctx.timers().start_timer_with_fixed_delay(
          TICK_KEY,
          Message::new(TimerMessage::Tick),
          Duration::from_secs(1),
        )?;
        self.record("received FirstTick -> started fixed-delay Tick (1000ms)".to_string());
      },
      | TimerMessage::Tick => {
        self.tick_count += 1;
        self.record(format!("received Tick #{}", self.tick_count));
        if self.tick_count == 2 {
          ctx.timers().cancel(TICK_KEY);
          let active = ctx.timers().is_timer_active(TICK_KEY);
          self.record(format!("cancelled timer key={TICK_KEY} active={active}"));
        }
      },
    }
    Ok(())
  }
}

fn drive_for(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK_STEP);
    clock.advance(delta);
    remaining -= delta;
    system.run_until_idle();
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = Arc::new(ManualClock::new());
  let log = Arc::new(Mutex::new(Vec::new()));

  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(64))
    .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-timers", Arc::new(ChannelBoundary::new()), setup);

  let actor_clock = Arc::clone(&clock);
  let actor_log = Arc::clone(&log);
  let timer_actor = system.actor_of(Props::new(move || TimerActor {
    clock: Arc::clone(&actor_clock),
    log: Arc::clone(&actor_log),
    tick_count: 0,
  }));
  system.run_until_idle();

  drive_for(&mut system, &clock, Duration::from_millis(100));
  timer_actor.tell(Message::new(TimerMessage::ReplaceKey), system.dead_letters());
  system.run_until_idle();

  drive_for(&mut system, &clock, Duration::from_millis(3900));

  let entries = log.lock().map_err(|err| io::Error::other(format!("timer log lock poisoned: {err}")))?;
  for entry in entries.iter() {
    writeln!(out, "{entry}")?;
  }
  drop(entries);

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(Duration::from_secs(5));
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
