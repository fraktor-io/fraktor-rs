// SPDX-License-Identifier: Apache-2.0

use std::{
  hint::black_box,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  routing::{RoundRobinRoutingLogic, Routee, Router},
};

const MESSAGES: u64 = 100;
const SPAWN_BATCH: u64 = 32;
const PING_PONG_ROUNDS: u64 = 50;
const ROUTER_ROUTEES: usize = 4;
const WAIT: Duration = Duration::from_secs(30);

struct Summer(Arc<AtomicU64>);

impl Actor for Summer {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let value = *message.downcast_ref::<u64>().expect("summer receives u64");
    self.0.fetch_add(value, Ordering::Relaxed);
    Ok(())
  }
}

struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let value = *message.downcast_ref::<u64>().expect("echo receives u64");
    let sender = context.sender();
    context.tell(&sender, value + 1);
    Ok(())
  }
}

fn tell(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedClassicTell", Arc::new(ChannelBoundary::new()));
  let total = Arc::new(AtomicU64::new(0));
  let sum = total.clone();
  let actor = system.actor_of(Props::new(move || Summer(sum.clone())));
  let mut group = c.benchmark_group("classic_actor");
  group.throughput(Throughput::Elements(MESSAGES));
  group.bench_function("tell_100", |b| {
    b.iter(|| {
      let before = total.load(Ordering::Relaxed);
      for value in 0..MESSAGES {
        actor.tell(black_box(value), actor.no_sender());
      }
      system.run_until_idle();
      assert_eq!(total.load(Ordering::Relaxed) - before, MESSAGES * (MESSAGES - 1) / 2, "every tell delivered");
    });
  });
  group.finish();
  system.terminate_and_run().await_result(WAIT).expect("classic tell system terminates");
}

fn ask(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedClassicAsk", Arc::new(ChannelBoundary::new()));
  let actor = system.actor_of(Props::new(|| Echo));
  c.bench_function("classic_actor/ask_round_trip", |b| {
    b.iter(|| {
      let reply = actor.ask(black_box(41_u64));
      system.run_until_idle();
      let answer = *reply.await_result(WAIT).downcast_ref::<u64>().expect("echo replies u64");
      assert_eq!(answer, 42, "echo replied");
    });
  });
  system.terminate_and_run().await_result(WAIT).expect("classic ask system terminates");
}

struct LifecycleCounter {
  started: Arc<AtomicU64>,
  stopped: Arc<AtomicU64>,
}

impl Actor for LifecycleCounter {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.started.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Ping {
  pong: ActorRef,
  completed: Arc<AtomicU64>,
}

impl Actor for Ping {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let remaining = *message.downcast_ref::<u64>().expect("ping receives u64");
    if remaining == 0 {
      self.completed.fetch_add(1, Ordering::Relaxed);
    } else {
      let self_ref = context.self_ref();
      self.pong.tell(remaining, self_ref);
    }
    Ok(())
  }
}

struct Pong;

impl Actor for Pong {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let remaining = *message.downcast_ref::<u64>().expect("pong receives u64");
    let sender = context.sender();
    context.tell(&sender, remaining - 1);
    Ok(())
  }
}

fn spawn_stop(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedClassicSpawnStop", Arc::new(ChannelBoundary::new()));
  let started = Arc::new(AtomicU64::new(0));
  let stopped = Arc::new(AtomicU64::new(0));
  let mut group = c.benchmark_group("classic_actor");
  group.throughput(Throughput::Elements(SPAWN_BATCH));
  group.bench_function("spawn_stop", |b| {
    b.iter(|| {
      let started_before = started.load(Ordering::Relaxed);
      let stopped_before = stopped.load(Ordering::Relaxed);
      for _ in 0..SPAWN_BATCH {
        let s = started.clone();
        let t = stopped.clone();
        let actor = system.actor_of(Props::new(move || LifecycleCounter { started: s.clone(), stopped: t.clone() }));
        system.stop(&actor);
      }
      system.run_until_idle();
      assert_eq!(started.load(Ordering::Relaxed) - started_before, SPAWN_BATCH, "every actor started");
      assert_eq!(stopped.load(Ordering::Relaxed) - stopped_before, SPAWN_BATCH, "every actor stopped");
    });
  });
  group.finish();
  system.terminate_and_run().await_result(WAIT).expect("classic spawn_stop system terminates");
}

fn ping_pong(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedClassicPingPong", Arc::new(ChannelBoundary::new()));
  let completed = Arc::new(AtomicU64::new(0));
  let pong = system.actor_of(Props::new(|| Pong));
  let done = completed.clone();
  let ping = system.actor_of(Props::new(move || Ping { pong: pong.clone(), completed: done.clone() }));
  system.run_until_idle();
  let mut group = c.benchmark_group("classic_actor");
  group.throughput(Throughput::Elements(PING_PONG_ROUNDS));
  group.bench_function("ping_pong", |b| {
    b.iter(|| {
      let before = completed.load(Ordering::Relaxed);
      ping.tell(black_box(PING_PONG_ROUNDS), ping.no_sender());
      system.run_until_idle();
      assert_eq!(completed.load(Ordering::Relaxed) - before, 1, "ping-pong completed all rounds");
    });
  });
  group.finish();
  system.terminate_and_run().await_result(WAIT).expect("classic ping_pong system terminates");
}

fn router_round_robin(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedClassicRouter", Arc::new(ChannelBoundary::new()));
  let totals: Vec<Arc<AtomicU64>> = (0..ROUTER_ROUTEES).map(|_| Arc::new(AtomicU64::new(0))).collect();
  let routees: Vec<Routee> = totals
    .iter()
    .map(|total| {
      let sum = total.clone();
      Routee::ActorRef(system.actor_of(Props::new(move || Summer(sum.clone()))))
    })
    .collect();
  system.run_until_idle();
  let router = Router::new(Arc::new(RoundRobinRoutingLogic::new()), routees);
  let dead_letters = system.dead_letters();
  let expected_total = MESSAGES * (MESSAGES - 1) / 2;
  let mut group = c.benchmark_group("classic_actor");
  group.throughput(Throughput::Elements(MESSAGES));
  group.bench_function("router_round_robin_100", |b| {
    b.iter(|| {
      let before: Vec<u64> = totals.iter().map(|t| t.load(Ordering::Relaxed)).collect();
      for value in 0..MESSAGES {
        router.route(Message::new(black_box(value)), dead_letters.clone(), &dead_letters);
      }
      system.run_until_idle();
      let deltas: Vec<u64> =
        totals.iter().zip(before.iter()).map(|(t, &prev)| t.load(Ordering::Relaxed) - prev).collect();
      assert!(deltas.iter().all(|&delta| delta > 0), "every routee received work");
      assert_eq!(deltas.iter().sum::<u64>(), expected_total, "every routed message delivered");
    });
  });
  group.finish();
  system.terminate_and_run().await_result(WAIT).expect("classic router system terminates");
}

criterion_group!(benches, tell, ask, spawn_stop, ping_pong, router_round_robin);
criterion_main!(benches);
