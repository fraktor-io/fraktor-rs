// SPDX-License-Identifier: Apache-2.0

//! Classic `ReceiveTimeout` and `NotInfluenceReceiveTimeout` example.
//!
//! Teaches:
//! - Setting an initial receive timeout in `Actor::pre_start` with `ActorContext::set_receive_timeout`
//! - Updating the timeout in response to a normal message (`"Hello"`)
//! - Marking a message with `NotInfluenceReceiveTimeout` and registering it so it does not reset the timer
//! - Handling `ReceiveTimeout` and disabling further timeouts with `ReceiveTimeoutSetting::Undefined`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#receive-timeout`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_receive_timeout`

use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;

use fraktor_examples::run_example;
#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(0)))
  }

  fn advance(&self, by: Duration) {
    let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
    self.0.fetch_add(nanos, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct Heartbeat;

impl NotInfluenceReceiveTimeout for Heartbeat {}

struct TimeoutActor {
  log: Arc<Mutex<mpsc::Sender<String>>>,
}

fn emit(tx: &Arc<Mutex<mpsc::Sender<String>>>, line: impl Into<String>) {
  if let Ok(guard) = tx.lock() {
    let _sent = guard.send(line.into());
  }
}

impl Actor for TimeoutActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(30)));
    emit(&self.log, "pre_start: timeout=30ms");
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"Hello") {
      ctx.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(100)));
      emit(&self.log, "received: Hello -> timeout=100ms");
    } else if message.is::<Heartbeat>() {
      emit(&self.log, "received: Heartbeat (no reset)");
    } else if let Some(timeout) = message.downcast_ref::<ReceiveTimeout>() {
      ctx.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      emit(&self.log, format!("received: ReceiveTimeout({}ms) -> disabled", timeout.timeout().as_millis()));
    }
    Ok(())
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let log = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-receive-timeout", Arc::new(ChannelBoundary::new()), setup);
  let clock = ControlledClock::new();
  system.set_clock(Arc::new(clock.clone()));
  system.register_not_influence_receive_timeout::<Heartbeat>();

  let actor_log = Arc::clone(&log);
  let actor = system.actor_of(Props::new(move || TimeoutActor { log: Arc::clone(&actor_log) }));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  clock.advance(Duration::from_millis(20));
  system.run_until_idle();

  actor.tell("Hello", no_sender.clone());
  system.run_until_idle();

  clock.advance(Duration::from_millis(60));
  actor.tell(Heartbeat, no_sender);
  system.run_until_idle();

  clock.advance(Duration::from_millis(40));
  system.run_until_idle();

  clock.advance(Duration::from_millis(200));
  system.run_until_idle();

  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
