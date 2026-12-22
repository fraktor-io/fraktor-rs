// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::VecDeque,
  hint::black_box,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput as DispatcherThroughput, DEFAULT_DISPATCHER_ID},
  message::Message,
  routing::{RoundRobinRoutingLogic, Routee, Router},
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};

const MESSAGES: u64 = 100;
const SPAWN_BATCH: u64 = 32;
const PING_PONG_ROUNDS: u64 = 50;
const ROUTER_ROUTEES: usize = 4;
const EXECUTOR_DISPATCHER: &str = "executor-dispatcher";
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

/// Starts two actors on `dispatcher` and returns the one that begins a game, with the number of games it has finished.
fn ping_pong_pair(system: &mut ActorSystem, dispatcher: &str) -> (ActorRef, Arc<AtomicU64>) {
  let completed = Arc::new(AtomicU64::new(0));
  let pong = system.actor_of(Props::new(|| Pong).with_dispatcher(dispatcher));
  let done = completed.clone();
  let ping = Props::new(move || Ping { pong: pong.clone(), completed: done.clone() }).with_dispatcher(dispatcher);
  (system.actor_of(ping), completed)
}

fn ping_pong(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedClassicPingPong", Arc::new(ChannelBoundary::new()));
  let (ping, completed) = ping_pong_pair(&mut system, DEFAULT_DISPATCHER_ID);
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

type Task = Box<dyn FnOnce() + Send>;

/// An executor whose tasks the calling thread runs. A dispatcher treats it like a thread pool, and no second thread
/// disturbs the count.
#[derive(Clone, Default)]
struct CallingThread(Arc<Mutex<VecDeque<Task>>>);

impl CallingThread {
  /// Runs the oldest task, and returns whether there was one.
  fn run_one(&self) -> bool {
    // The task submits the next one, so the lock is released first.
    let oldest = self.0.lock().expect("task queue").pop_front();
    oldest.map(|task| task()).is_some()
  }
}

impl DispatcherExecutor for CallingThread {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    self.0.lock().expect("task queue").push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for CallingThread {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

fn ping_pong_on_executor(c: &mut Criterion) {
  let executor = CallingThread::default();
  let dispatchers = Dispatchers::with_defaults().with_executor(
    EXECUTOR_DISPATCHER,
    Arc::new(executor.clone()),
    DispatcherThroughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("CodspeedClassicExecutorPingPong", Arc::new(ChannelBoundary::new()), setup);
  let (ping, completed) = ping_pong_pair(&mut system, EXECUTOR_DISPATCHER);
  system.run_until_idle();
  while executor.run_one() {
    system.run_until_idle();
  }
  let mut group = c.benchmark_group("classic_actor");
  group.throughput(Throughput::Elements(PING_PONG_ROUNDS));
  group.bench_function("ping_pong_on_executor", |b| {
    b.iter(|| {
      let before = completed.load(Ordering::Relaxed);
      ping.tell(black_box(PING_PONG_ROUNDS), ping.no_sender());
      while executor.run_one() {}
      assert_eq!(completed.load(Ordering::Relaxed) - before, 1, "ping-pong completed all rounds");
    });
  });
  group.finish();
  system.terminate_and_run().await_result(WAIT).expect("classic executor ping_pong system terminates");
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

criterion_group!(benches, tell, ask, spawn_stop, ping_pong, ping_pong_on_executor, router_round_robin);
criterion_main!(benches);
