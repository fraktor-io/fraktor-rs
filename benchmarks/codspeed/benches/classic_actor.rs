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
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

const MESSAGES: u64 = 100;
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

criterion_group!(benches, tell, ask);
criterion_main!(benches);
