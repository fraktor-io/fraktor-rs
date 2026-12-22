// SPDX-License-Identifier: Apache-2.0

//! Classic worker pool pattern (`Master` holding a `Router` and replacing terminated workers).
//!
//! Teaches:
//! - Embedding `Router` with `RoundRobinRoutingLogic` inside a `Master` actor
//! - Watching child `Worker` routees with `ActorContext::watch`
//! - Replacing a terminated worker on `Terminated` via `remove_routee` and `add_routee`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/routing/RouterDocSpec.scala` (`#router-in-actor`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_worker_pool`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::RoundRobinRoutingLogic;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::Router;
use fraktor_examples::run_example;

const TIMEOUT: Duration = Duration::from_secs(5);
const POOL_SIZE: usize = 3;

#[derive(Clone, Debug)]
struct Work {
  payload: String,
}

struct StopFirstWorker;

struct Worker {
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for Worker {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(work) = message.downcast_ref::<Work>() {
      let line = format!("processed:{} by {}", work.payload, ctx.self_ref().path().name());
      if let Ok(tx) = self.events.lock() {
        let _sent = tx.send(line);
      }
    }
    Ok(())
  }
}

struct Master {
  router: Router,
  next_worker_id: usize,
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Master {
  fn new(events: Arc<Mutex<mpsc::Sender<String>>>) -> Self {
    Self { router: Router::new(Arc::new(RoundRobinRoutingLogic::new()), Vec::new()), next_worker_id: 1, events }
  }

  fn spawn_worker(&mut self, ctx: &mut ActorContext<'_>) -> Routee {
    let name = format!("worker-{}", self.next_worker_id);
    self.next_worker_id += 1;
    let events = Arc::clone(&self.events);
    let worker = ctx
      .actor_of(Props::new(move || Worker { events: Arc::clone(&events) }), &name)
      .unwrap_or_else(|err| panic!("failed to spawn {name}: {err}"));
    ctx.watch(&worker);
    Routee::ActorRef(worker)
  }

  fn emit(&self, line: String) {
    if let Ok(tx) = self.events.lock() {
      let _sent = tx.send(line);
    }
  }
}

impl Actor for Master {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mut routees = Vec::with_capacity(POOL_SIZE);
    for _ in 0..POOL_SIZE {
      routees.push(self.spawn_worker(ctx));
    }
    self.router = self.router.with_routees(routees);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Work>() {
      self.router.route(message, ctx.sender(), &ctx.dead_letters());
      return Ok(());
    }
    if message.is::<StopFirstWorker>() {
      if let Some(Routee::ActorRef(first)) = self.router.routees().first() {
        first.tell(PoisonPill, ctx.self_ref());
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let dead_name = terminated.target().path().name().to_string();
      self.router = self.router.remove_routee(&Routee::ActorRef(terminated.target().clone()));
      let replacement = self.spawn_worker(ctx);
      let new_name = match &replacement {
        | Routee::ActorRef(actor_ref) => actor_ref.path().name().to_string(),
        | _ => String::from("unknown"),
      };
      self.router = self.router.add_routee(replacement);
      self.emit(format!("replaced:{dead_name}->{new_name} pool_size={}", self.router.routees().len()));
    }
    Ok(())
  }
}

fn drain_events(rx: &mpsc::Receiver<String>, count: usize) -> io::Result<Vec<String>> {
  let mut lines = Vec::with_capacity(count);
  for index in 0..count {
    let line =
      rx.try_recv().map_err(|err| io::Error::other(format!("expected event #{}, got error: {err}", index + 1)))?;
    lines.push(line);
  }
  Ok(lines)
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let events = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-worker-pool", Arc::new(ChannelBoundary::new()), setup);
  let master = system
    .actor_of_named(Props::new(move || Master::new(Arc::clone(&events))), "master")
    .map_err(|err| io::Error::other(format!("failed to spawn master: {err}")))?;
  system.run_until_idle();

  for index in 1..=3 {
    master.tell(Work { payload: format!("job-{index}") }, system.dead_letters());
  }
  system.run_until_idle();
  for line in drain_events(&rx, 3)? {
    writeln!(out, "{line}")?;
  }

  master.tell(StopFirstWorker, system.dead_letters());
  system.run_until_idle();
  for line in drain_events(&rx, 1)? {
    writeln!(out, "{line}")?;
  }

  for index in 4..=6 {
    master.tell(Work { payload: format!("job-{index}") }, system.dead_letters());
  }
  system.run_until_idle();
  for line in drain_events(&rx, 3)? {
    writeln!(out, "{line}")?;
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(TIMEOUT)
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
