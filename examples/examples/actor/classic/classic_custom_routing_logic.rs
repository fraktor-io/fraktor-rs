// SPDX-License-Identifier: Apache-2.0

//! Custom `RoutingLogic` (`RedundancyRoutingLogic`) and `CustomRoutee` example.
//!
//! Teaches:
//! - Implementing `RoutingLogic` to fan out each message to `nbr_copies` routees via
//!   `Routee::Several`
//! - Unit-testing a custom `RoutingLogic` with `Routee::Custom(Arc<dyn CustomRoutee>)`
//! - Wiring the custom logic into a `Router` backed by `Storage` actors
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/routing/CustomRouterDocSpec.scala` (`#routing-logic`,
//!   `#unit-test-logic`, `#usage-1`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_custom_routing_logic`

use std::{
  io::{self, Write},
  mem,
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::CustomRoutee;
use fraktor_actor_kernel::kernel::routing::RoundRobinRoutingLogic;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::Router;
use fraktor_actor_kernel::kernel::routing::RoutingLogic;
use fraktor_examples::run_example;

const TIMEOUT: Duration = Duration::from_secs(5);

struct RedundancyRoutingLogic {
  nbr_copies: usize,
  round_robin: RoundRobinRoutingLogic,
}

impl RedundancyRoutingLogic {
  const fn new(nbr_copies: usize) -> Self {
    Self { nbr_copies, round_robin: RoundRobinRoutingLogic::new() }
  }
}

impl RoutingLogic for RedundancyRoutingLogic {
  fn select<'a>(&self, message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() || self.nbr_copies == 0 {
      return SelectedRoutee::None;
    }
    let mut targets = Vec::with_capacity(self.nbr_copies);
    for _ in 0..self.nbr_copies {
      targets.push(self.round_robin.select(message, routees).into_routee());
    }
    SelectedRoutee::Owned(Routee::Several(DropOneByOne(targets)))
  }
}

struct TestRoutee {
  id: usize,
  log: Arc<Mutex<Vec<usize>>>,
}

impl CustomRoutee for TestRoutee {
  fn send(&self, _message: Message, _sender: ActorRef) {
    if let Ok(mut entries) = self.log.lock() {
      entries.push(self.id);
    }
  }
}

struct StorageActor {
  replies: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for StorageActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(payload) = message.downcast_ref::<String>() {
      let entry = format!("{}:{payload}", ctx.self_ref().path().name());
      if let Ok(tx) = self.replies.lock() {
        let _sent = tx.send(entry);
      }
    }
    Ok(())
  }
}

fn demo_unit_test_logic(dead_letters: &ActorRef, out: &mut dyn Write) -> io::Result<()> {
  let logic = RedundancyRoutingLogic::new(3);
  let log = Arc::new(Mutex::new(Vec::new()));
  let routees: Vec<Routee> = (1..=7)
    .map(|id| {
      let custom: Arc<dyn CustomRoutee> = Arc::new(TestRoutee { id, log: Arc::clone(&log) });
      Routee::Custom(custom)
    })
    .collect();

  for round in 1..=3 {
    let msg = Message::new(String::from("msg"));
    let selected = logic.select(&msg, &routees);
    selected.send(msg, dead_letters.clone());
    let batch: Vec<usize> = log.lock().map_or_else(|_| Vec::new(), |mut entries| mem::take(&mut *entries));
    writeln!(out, "unit_test_round_{round}: {batch:?}")?;
  }
  Ok(())
}

fn demo_storage_router(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let replies = Arc::new(Mutex::new(tx));
  let mut routees = Vec::with_capacity(5);
  for index in 1..=5 {
    let shared = Arc::clone(&replies);
    let actor = system
      .actor_of_named(Props::new(move || StorageActor { replies: Arc::clone(&shared) }), &format!("s{index}"))
      .map_err(|err| io::Error::other(format!("failed to spawn s{index}: {err}")))?;
    routees.push(Routee::ActorRef(actor));
  }
  system.run_until_idle();

  let router = Router::new(Arc::new(RedundancyRoutingLogic::new(3)), routees);
  let dead_letters = system.dead_letters();

  for label in ["important", "very-important"] {
    router.route(Message::new(String::from(label)), dead_letters.clone(), &dead_letters);
    system.run_until_idle();
    let mut delivered = Vec::with_capacity(3);
    for _ in 0..3 {
      let item = rx.try_recv().map_err(|err| io::Error::other(format!("missing storage reply: {err}")))?;
      delivered.push(item);
    }
    writeln!(out, "storage_router_{label}: {}", delivered.join(", "))?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-custom-routing-logic", Arc::new(ChannelBoundary::new()), setup);
  let dead_letters = system.dead_letters();

  demo_unit_test_logic(&dead_letters, out)?;
  demo_storage_router(&mut system, out)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TIMEOUT);
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
