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
  behavior::{Behavior, Behaviors},
};

const MESSAGES: u64 = 100;
const ASKS: u64 = 10;
const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct Increment {
  value:    u64,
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

criterion_group!(benches, tell, ask);
criterion_main!(benches);
