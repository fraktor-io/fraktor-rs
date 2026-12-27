// SPDX-License-Identifier: Apache-2.0

//! Classic pool and group router strategies and routee management.
//!
//! Teaches:
//! - Pool and group routers for `RoundRobin`, `Random`, `Broadcast`, and
//!   `ScatterGatherFirstCompleted`
//! - `SmallestMailbox` pool router and direct `SmallestMailboxRoutingLogic::select`
//! - Management messages: `GetRoutees`, `AdjustPoolSize`, `AddRoutee`, `RemoveRoutee`
//! - `Broadcast` envelopes and shutting down a pool with `Broadcast(PoisonPill)`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/routing/RouterDocSpec.scala` (`#round-robin-pool-2`,
//!   `#round-robin-group-2`, `#random-pool-2`, `#random-group-2`, `#smallest-mailbox-pool-2`,
//!   `#broadcast-pool-2`, `#broadcast-group-2`, `#scatter-gather-pool-2`,
//!   `#scatter-gather-group-2`, `#broadcastDavyJonesWarning`, `#broadcastPoisonPill`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_router_pool_group`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::AddRoutee;
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::RemoveRoutee;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::Broadcast;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::RoutingLogic;
use fraktor_actor_kernel::kernel::routing::SmallestMailboxRoutingLogic;
use fraktor_examples::run_example;

const TIMEOUT: Duration = Duration::from_secs(5);

struct EchoWorker {
  fixed_reply: Option<&'static str>,
  silent: bool,
}

impl Actor for EchoWorker {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if self.silent {
      return Ok(());
    }
    if let Some(text) = message.downcast_ref::<String>() {
      let reply = match self.fixed_reply {
        | Some(tag) => format!("{tag}:{text}"),
        | None => format!("{}:{text}", ctx.self_ref().path().name()),
      };
      ctx.sender().tell(reply, ctx.self_ref());
    }
    Ok(())
  }
}

struct Collector {
  tx: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for Collector {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(reply) = message.downcast_ref::<String>() {
      if let Ok(tx) = self.tx.lock() {
        let _sent = tx.send(reply.clone());
      }
    }
    Ok(())
  }
}

fn spawn_collector(system: &mut ActorSystem) -> (ActorRef, mpsc::Receiver<String>) {
  let (tx, rx) = mpsc::channel();
  let shared = Arc::new(Mutex::new(tx));
  let collector = system.actor_of(Props::new(move || Collector { tx: Arc::clone(&shared) }));
  (collector, rx)
}

fn drain_replies(rx: &mpsc::Receiver<String>, count: usize) -> io::Result<Vec<String>> {
  let mut replies = Vec::with_capacity(count);
  for index in 0..count {
    let reply =
      rx.try_recv().map_err(|err| io::Error::other(format!("expected reply #{}, got error: {err}", index + 1)))?;
    replies.push(reply);
  }
  Ok(replies)
}

fn query_routee_count(system: &mut ActorSystem, router: &ActorRef) -> io::Result<usize> {
  let future = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    future.try_await_result(TIMEOUT).map_err(|err| io::Error::other(format!("GetRoutees failed: {err:?}")))?;
  let routees = reply.downcast_ref::<Routees>().ok_or_else(|| io::Error::other("GetRoutees reply was not Routees"))?;
  Ok(routees.routees().len())
}

fn demo_round_robin_pool(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let (collector, rx) = spawn_collector(system);
  let props = Props::new(|| EchoWorker { fixed_reply: None, silent: false })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 3));
  let router = system.actor_of(props);
  system.run_until_idle();

  for index in 1..=4 {
    router.tell(format!("job-{index}"), collector.clone());
    system.run_until_idle();
  }
  let replies = drain_replies(&rx, 4)?;
  writeln!(out, "round_robin_pool: {}", replies.join(", "))?;

  let initial = query_routee_count(system, &router)?;
  router.tell(AdjustPoolSize::new(1), system.dead_letters());
  system.run_until_idle();
  let grown = query_routee_count(system, &router)?;
  router.tell(AdjustPoolSize::new(-2), system.dead_letters());
  system.run_until_idle();
  let shrunk = query_routee_count(system, &router)?;
  writeln!(out, "pool_adjust_size: initial={initial} grown={grown} shrunk={shrunk}")?;

  router.tell(Broadcast::new(String::from("davy-jones")), collector);
  system.run_until_idle();
  let mut warned = drain_replies(&rx, shrunk)?;
  warned.sort();
  writeln!(out, "broadcast_envelope: count={} replies={}", warned.len(), warned.join(", "))?;

  router.tell(Broadcast::new(PoisonPill), system.dead_letters());
  system.run_until_idle();
  writeln!(out, "broadcast_poison_pill: router_stopped={}", router.is_terminated())?;
  Ok(())
}

fn demo_round_robin_group(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let (collector, rx) = spawn_collector(system);
  for name in ["w1", "w2", "w3"] {
    system
      .actor_of_named(Props::new(|| EchoWorker { fixed_reply: None, silent: false }), name)
      .map_err(|err| io::Error::other(format!("failed to spawn {name}: {err}")))?;
  }
  let w4 = system
    .actor_of_named(Props::new(|| EchoWorker { fixed_reply: None, silent: false }), "w4")
    .map_err(|err| io::Error::other(format!("failed to spawn w4: {err}")))?;

  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::RoundRobin,
    vec![String::from("/user/w1"), String::from("/user/w2"), String::from("/user/w3")],
  )));
  system.run_until_idle();

  for index in 1..=4 {
    router.tell(format!("g-{index}"), collector.clone());
    system.run_until_idle();
  }
  let replies = drain_replies(&rx, 4)?;
  writeln!(out, "round_robin_group: {}", replies.join(", "))?;

  let before = query_routee_count(system, &router)?;
  router.tell(AddRoutee::new(Routee::ActorRef(w4.clone())), system.dead_letters());
  system.run_until_idle();
  let added = query_routee_count(system, &router)?;
  router.tell(RemoveRoutee::new(Routee::ActorRef(w4)), system.dead_letters());
  system.run_until_idle();
  let removed = query_routee_count(system, &router)?;
  writeln!(out, "group_manage_routees: before={before} added={added} removed={removed}")?;
  Ok(())
}

fn demo_random_and_broadcast(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let (collector, rx) = spawn_collector(system);
  let random_pool = system.actor_of(
    Props::new(|| EchoWorker { fixed_reply: Some("pool"), silent: false })
      .with_router(RouterConfig::new(PoolKind::Random, 3)),
  );
  let random_group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::Random,
    vec![String::from("/user/w1"), String::from("/user/w2"), String::from("/user/w3")],
  )));
  system.run_until_idle();

  for index in 1..=6 {
    random_pool.tell(format!("r-{index}"), collector.clone());
  }
  system.run_until_idle();
  let pool_replies = drain_replies(&rx, 6)?;
  let pool_valid = pool_replies.iter().all(|r| r.starts_with("pool:r-"));
  writeln!(out, "random_pool: received={} all_valid={pool_valid}", pool_replies.len())?;

  for index in 1..=6 {
    random_group.tell(format!("rg-{index}"), collector.clone());
  }
  system.run_until_idle();
  let group_replies = drain_replies(&rx, 6)?;
  let group_valid = group_replies.iter().all(|r| r.starts_with("w1:") || r.starts_with("w2:") || r.starts_with("w3:"));
  writeln!(out, "random_group: received={} all_valid={group_valid}", group_replies.len())?;

  let broadcast_pool = system.actor_of(
    Props::new(|| EchoWorker { fixed_reply: None, silent: false })
      .with_router(RouterConfig::new(PoolKind::Broadcast, 3)),
  );
  let broadcast_group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::Broadcast,
    vec![String::from("/user/w1"), String::from("/user/w2"), String::from("/user/w3")],
  )));
  system.run_until_idle();

  broadcast_pool.tell(String::from("alert"), collector.clone());
  system.run_until_idle();
  let mut bpool = drain_replies(&rx, 3)?;
  bpool.sort();
  writeln!(out, "broadcast_pool: {}", bpool.join(", "))?;

  broadcast_group.tell(String::from("alert"), collector);
  system.run_until_idle();
  let mut bgroup = drain_replies(&rx, 3)?;
  bgroup.sort();
  writeln!(out, "broadcast_group: {}", bgroup.join(", "))?;
  Ok(())
}

fn demo_smallest_mailbox_and_scatter_gather(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let (collector, rx) = spawn_collector(system);
  let sm_pool = system.actor_of(
    Props::new(|| EchoWorker { fixed_reply: Some("sm"), silent: false })
      .with_router(RouterConfig::new(PoolKind::SmallestMailbox, 3)),
  );
  system.run_until_idle();
  for index in 1..=3 {
    sm_pool.tell(format!("task-{index}"), collector.clone());
  }
  system.run_until_idle();
  let sm_replies = drain_replies(&rx, 3)?;
  writeln!(out, "smallest_mailbox_pool: {}", sm_replies.join(", "))?;

  let busy = system
    .actor_of_named(Props::new(|| EchoWorker { fixed_reply: None, silent: false }), "sm-busy")
    .map_err(|err| io::Error::other(format!("failed to spawn sm-busy: {err}")))?;
  let idle = system
    .actor_of_named(Props::new(|| EchoWorker { fixed_reply: None, silent: false }), "sm-idle")
    .map_err(|err| io::Error::other(format!("failed to spawn sm-idle: {err}")))?;
  system.run_until_idle();
  busy.tell(String::from("queued-1"), system.dead_letters());
  busy.tell(String::from("queued-2"), system.dead_letters());
  let logic = SmallestMailboxRoutingLogic::new();
  let routees = [Routee::ActorRef(busy), Routee::ActorRef(idle)];
  let chosen = logic.select(&Message::new(String::from("pick")), &routees);
  let chosen_name = match chosen {
    | SelectedRoutee::One(Routee::ActorRef(actor_ref)) => actor_ref.path().name().to_string(),
    | _ => String::from("other"),
  };
  system.run_until_idle();
  writeln!(out, "smallest_mailbox_logic: chosen={chosen_name}")?;

  let sg_pool = system.actor_of(
    Props::new(|| EchoWorker { fixed_reply: Some("fast"), silent: false })
      .with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: TIMEOUT }, 3)),
  );
  system
    .actor_of_named(Props::new(|| EchoWorker { fixed_reply: None, silent: true }), "sg-slow")
    .map_err(|err| io::Error::other(format!("failed to spawn sg-slow: {err}")))?;
  system
    .actor_of_named(Props::new(|| EchoWorker { fixed_reply: None, silent: false }), "sg-fast")
    .map_err(|err| io::Error::other(format!("failed to spawn sg-fast: {err}")))?;
  let sg_group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::ScatterGatherFirstCompleted { within: TIMEOUT },
    vec![String::from("/user/sg-slow"), String::from("/user/sg-fast")],
  )));
  system.run_until_idle();

  let pool_ask = sg_pool.ask(String::from("ping"));
  system.run_until_idle();
  let pool_ans = pool_ask
    .try_await_result(TIMEOUT)
    .map_err(|err| io::Error::other(format!("scatter-gather pool ask failed: {err:?}")))?;
  let pool_text =
    pool_ans.downcast_ref::<String>().ok_or_else(|| io::Error::other("scatter-gather pool reply was not String"))?;
  writeln!(out, "scatter_gather_pool: {pool_text}")?;

  let group_ask = sg_group.ask(String::from("ping"));
  system.run_until_idle();
  let group_ans = group_ask
    .try_await_result(TIMEOUT)
    .map_err(|err| io::Error::other(format!("scatter-gather group ask failed: {err:?}")))?;
  let group_text =
    group_ans.downcast_ref::<String>().ok_or_else(|| io::Error::other("scatter-gather group reply was not String"))?;
  writeln!(out, "scatter_gather_group: {group_text}")?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-router-pool-group", Arc::new(ChannelBoundary::new()), setup);
  demo_round_robin_pool(&mut system, out)?;
  demo_round_robin_group(&mut system, out)?;
  demo_random_and_broadcast(&mut system, out)?;
  demo_smallest_mailbox_and_scatter_gather(&mut system, out)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TIMEOUT);
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
