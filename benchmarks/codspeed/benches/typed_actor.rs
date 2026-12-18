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
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};

const MESSAGES: u64 = 100;
const ASKS: u64 = 10;
const SPAWN_BATCH: u64 = 32;
const PING_PONG_ROUNDS: u64 = 50;
const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct Increment {
  value: u64,
  reply_to: ActorRef<u64>,
}

enum Asker {
  Start(u64),
  Answer(u64),
}

fn summer(total: Arc<AtomicU64>) -> Behavior<u64> {
  Behaviors::receive_message(move |value| {
    total.fetch_add(value, Ordering::Relaxed);
    Behaviors::same()
  })
}

fn incrementer() -> Behavior<Increment> {
  Behaviors::receive_message(|request: Increment| {
    request.reply_to.tell(request.value + 1);
    Behaviors::same()
  })
}

/// Asks the incrementer in sequence from `Start(n)` until an answer reaches `ASKS`, sending each
/// ask once the previous answer arrives and counting every answer in `answered`.
fn asker(answered: Arc<AtomicU64>) -> Behavior<Asker> {
  Behaviors::setup(move |context| {
    let target = context.spawn_anonymous(incrementer());
    let answered = answered.clone();
    Behaviors::receive(move |context, message| {
      let next = match message {
        | Asker::Start(n) => n,
        | Asker::Answer(value) => {
          answered.fetch_add(1, Ordering::Relaxed);
          if value == ASKS {
            return Behaviors::same();
          }
          value
        },
      };
      context.ask(
        &target,
        WAIT,
        move |reply_to| Increment { value: next, reply_to },
        |answer| Asker::Answer(answer.expect("incrementer answers in time")),
      );
      Behaviors::same()
    })
  })
}

fn tell(c: &mut Criterion) {
  let mut fixture = None;
  let mut group = c.benchmark_group("typed_actor");
  group.throughput(Throughput::Elements(MESSAGES));
  group.bench_function("tell_100", |b| {
    let (system, total) = fixture.get_or_insert_with(|| {
      let total = Arc::new(AtomicU64::new(0));
      let mut system = ActorSystem::new(summer(total.clone()), "CodspeedTypedTell", Arc::new(ChannelBoundary::new()));
      system.run_until_idle();
      (system, total)
    });
    b.iter(|| {
      let before = total.load(Ordering::Relaxed);
      for value in 0..MESSAGES {
        system.tell(black_box(value));
      }
      system.run_until_idle();
      assert_eq!(total.load(Ordering::Relaxed) - before, MESSAGES * (MESSAGES - 1) / 2, "every tell delivered");
    });
  });
  group.finish();
  if let Some((mut system, _)) = fixture {
    let terminated = system.terminate();
    system.run_until_idle();
    terminated.await_result(WAIT).expect("typed tell system terminates");
  }
}

fn ask(c: &mut Criterion) {
  let mut fixture = None;
  let mut group = c.benchmark_group("typed_actor");
  group.throughput(Throughput::Elements(ASKS));
  group.bench_function("ask_10", |b| {
    let (system, answered) = fixture.get_or_insert_with(|| {
      let answered = Arc::new(AtomicU64::new(0));
      let mut system = ActorSystem::new(asker(answered.clone()), "CodspeedTypedAsk", Arc::new(ChannelBoundary::new()));
      system.run_until_idle();
      (system, answered)
    });
    b.iter(|| {
      let before = answered.load(Ordering::Relaxed);
      system.tell(Asker::Start(black_box(0)));
      system.run_until_idle();
      assert_eq!(answered.load(Ordering::Relaxed) - before, ASKS, "every ask answered");
    });
  });
  group.finish();
  if let Some((mut system, _)) = fixture {
    let terminated = system.terminate();
    system.run_until_idle();
    terminated.await_result(WAIT).expect("typed ask system terminates");
  }
}

enum PingMessage {
  Start(u64),
  Pong(u64),
}

struct PongMessage {
  remaining: u64,
  reply_to: ActorRef<PingMessage>,
}

fn spawn_stop_guardian(started: Arc<AtomicU64>, stopped: Arc<AtomicU64>) -> Behavior<u64> {
  Behaviors::receive(move |context, batch| {
    for _ in 0..batch {
      let started = started.clone();
      let stopped = stopped.clone();
      let child = context.spawn_anonymous::<()>(Behaviors::setup(move |_ctx| {
        started.fetch_add(1, Ordering::Relaxed);
        let stopped = stopped.clone();
        Behaviors::receive_signal(move |_ctx, signal: &Signal| {
          if matches!(signal, Signal::PostStop) {
            stopped.fetch_add(1, Ordering::Relaxed);
          }
          Behaviors::same()
        })
      }));
      context.stop(&child);
    }
    Behaviors::same()
  })
}

fn ponger() -> Behavior<PongMessage> {
  Behaviors::receive_message(|message: PongMessage| {
    message.reply_to.tell(PingMessage::Pong(message.remaining - 1));
    Behaviors::same()
  })
}

fn pinger(completed: Arc<AtomicU64>) -> Behavior<PingMessage> {
  Behaviors::setup(move |context| {
    let target = context.spawn_anonymous(ponger());
    let completed = completed.clone();
    Behaviors::receive(move |context, message| {
      let remaining = match message {
        | PingMessage::Start(rounds) => rounds,
        | PingMessage::Pong(0) => {
          completed.fetch_add(1, Ordering::Relaxed);
          return Behaviors::same();
        },
        | PingMessage::Pong(rounds) => rounds,
      };
      target.tell(PongMessage { remaining, reply_to: context.self_ref() });
      Behaviors::same()
    })
  })
}

fn spawn_stop(c: &mut Criterion) {
  let mut fixture = None;
  let mut group = c.benchmark_group("typed_actor");
  group.throughput(Throughput::Elements(SPAWN_BATCH));
  group.bench_function("spawn_stop", |b| {
    let (system, started, stopped) = fixture.get_or_insert_with(|| {
      let started = Arc::new(AtomicU64::new(0));
      let stopped = Arc::new(AtomicU64::new(0));
      let mut system = ActorSystem::new(
        spawn_stop_guardian(started.clone(), stopped.clone()),
        "CodspeedTypedSpawnStop",
        Arc::new(ChannelBoundary::new()),
      );
      system.run_until_idle();
      (system, started, stopped)
    });
    b.iter(|| {
      let started_before = started.load(Ordering::Relaxed);
      let stopped_before = stopped.load(Ordering::Relaxed);
      system.tell(black_box(SPAWN_BATCH));
      system.run_until_idle();
      assert_eq!(started.load(Ordering::Relaxed) - started_before, SPAWN_BATCH, "every typed actor started");
      assert_eq!(stopped.load(Ordering::Relaxed) - stopped_before, SPAWN_BATCH, "every typed actor stopped");
    });
  });
  group.finish();
  if let Some((mut system, _, _)) = fixture {
    let terminated = system.terminate();
    system.run_until_idle();
    terminated.await_result(WAIT).expect("typed spawn_stop system terminates");
  }
}

fn ping_pong(c: &mut Criterion) {
  let mut fixture = None;
  let mut group = c.benchmark_group("typed_actor");
  group.throughput(Throughput::Elements(PING_PONG_ROUNDS));
  group.bench_function("ping_pong", |b| {
    let (system, completed) = fixture.get_or_insert_with(|| {
      let completed = Arc::new(AtomicU64::new(0));
      let mut system =
        ActorSystem::new(pinger(completed.clone()), "CodspeedTypedPingPong", Arc::new(ChannelBoundary::new()));
      system.run_until_idle();
      (system, completed)
    });
    b.iter(|| {
      let before = completed.load(Ordering::Relaxed);
      system.tell(PingMessage::Start(black_box(PING_PONG_ROUNDS)));
      system.run_until_idle();
      assert_eq!(completed.load(Ordering::Relaxed) - before, 1, "typed ping-pong completed all rounds");
    });
  });
  group.finish();
  if let Some((mut system, _)) = fixture {
    let terminated = system.terminate();
    system.run_until_idle();
    terminated.await_result(WAIT).expect("typed ping_pong system terminates");
  }
}

criterion_group!(benches, tell, ask, spawn_stop, ping_pong);
criterion_main!(benches);
