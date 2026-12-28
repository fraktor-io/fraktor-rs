// SPDX-License-Identifier: Apache-2.0

//! Typed `BehaviorInterceptor` example composing partial handlers with `Behaviors::intercept`.
//!
//! Teaches:
//! - Wrapping a behavior with `Behaviors::intercept` and a custom `BehaviorInterceptor`
//! - Intercepting start, messages, and signals via `around_start`, `around_receive`, and `around_signal`
//! - Composing independent stateful sub-behaviors without shared mutable counters
//! - Deduplicating interceptors in a behavior stack with `is_same`
//!
//! Source note:
//! No Pekko docs original (fraktor extension, inspired by `OrElseSpec.scala` in Pekko's test suite).
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_behavior_interceptor`

use std::{
  io::{self, Write},
  mem,
  sync::Mutex,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, PreStartTarget, ReceiveTarget,
    Signal, SignalTarget,
  },
  context::ActorContext,
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone)]
enum Ping {
  Ping1(ActorRef<Pong>),
  Ping2(ActorRef<Pong>),
  Ping3(ActorRef<Pong>),
}

#[derive(Debug, PartialEq, Eq)]
struct Pong {
  handler: &'static str,
  count: i32,
}

struct OrElseInterceptor {
  handlers: Mutex<Vec<Behavior<Ping>>>,
  events: ActorRef<String>,
}

impl OrElseInterceptor {
  fn new(handlers: Vec<Behavior<Ping>>, events: ActorRef<String>) -> Self {
    Self { handlers: Mutex::new(handlers), events }
  }

  fn handler_at(&self, index: usize) -> Option<Behavior<Ping>> {
    self.handlers.lock().ok().and_then(|guard| guard.get(index).cloned())
  }

  fn replace_handler(&self, index: usize, next: Behavior<Ping>) {
    let previous = self.handlers.lock().ok().and_then(|mut guard| {
      let slot = guard.get_mut(index)?;
      Some(mem::replace(slot, next))
    });
    drop(previous);
  }
}

impl BehaviorInterceptor<Ping> for OrElseInterceptor {
  fn around_start(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    target: &PreStartTarget<'_, Ping>,
  ) -> Result<Behavior<Ping>, ActorError> {
    let mut index = 0;
    while let Some(handler) = self.handler_at(index) {
      let started = handler.start(ctx)?;
      self.replace_handler(index, started);
      index += 1;
    }
    self.events.tell(format!("interceptor: started {index} handlers"));
    target.start(ctx)
  }

  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    message: Ping,
    target: &ReceiveTarget<'_, Ping>,
  ) -> Result<PartialReceive<Ping>, ActorError> {
    let mut index = 0;
    while let Some(handler) = self.handler_at(index) {
      let next = handler.interpret_message(ctx, message.clone())?.into_behavior();
      if next.is_unhandled() {
        index += 1;
      } else if !next.is_alive() {
        return Ok(PartialReceive::Handled(next));
      } else {
        let canonical = next.canonicalize(&handler, ctx)?;
        self.replace_handler(index, canonical);
        return Ok(PartialReceive::Handled(Behaviors::same()));
      }
    }
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    signal: &Signal,
    target: &SignalTarget<'_, Ping>,
  ) -> Result<Behavior<Ping>, ActorError> {
    if matches!(signal, Signal::PostStop) {
      self.events.tell("interceptor: PostStop".to_string());
    }
    target.apply(ctx, signal)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.as_any().is::<Self>()
  }
}

fn ping1(count: i32) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping1(reply_to) => {
      let next = count + 1;
      reply_to.tell(Pong { handler: "ping1", count: next });
      PartialReceive::Handled(ping1(next))
    },
    | other @ (Ping::Ping2(_) | Ping::Ping3(_)) => PartialReceive::Unhandled(other),
  })
}

fn ping2(count: i32) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping2(reply_to) => {
      let next = count + 1;
      reply_to.tell(Pong { handler: "ping2", count: next });
      PartialReceive::Handled(ping2(next))
    },
    | other @ (Ping::Ping1(_) | Ping::Ping3(_)) => PartialReceive::Unhandled(other),
  })
}

fn ping3(count: i32) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping3(reply_to) => {
      let next = count + 1;
      reply_to.tell(Pong { handler: "ping3", count: next });
      PartialReceive::Handled(ping3(next))
    },
    | other @ (Ping::Ping1(_) | Ping::Ping2(_)) => PartialReceive::Unhandled(other),
  })
}

fn composed_ping(events: ActorRef<String>) -> Behavior<Ping> {
  let handlers = vec![ping1(0), ping2(0), ping3(0)];
  Behaviors::intercept(move || OrElseInterceptor::new(handlers.clone(), events.clone()), Behaviors::empty())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut testkit = ActorTestKit::with_setup("typed-behavior-interceptor", setup);
  let events = testkit.create_test_probe::<String>();
  let pong_probe = testkit.create_test_probe::<Pong>();
  let reply_to = pong_probe.actor_ref().clone();

  let actor = testkit.spawn_named(composed_ping(events.actor_ref().clone()), "or-else");
  writeln!(out, "{}", events.receive_message())?;

  let sequence = [
    Ping::Ping1(reply_to.clone()),
    Ping::Ping1(reply_to.clone()),
    Ping::Ping2(reply_to.clone()),
    Ping::Ping3(reply_to.clone()),
    Ping::Ping2(reply_to.clone()),
    Ping::Ping1(reply_to),
  ];
  for command in sequence {
    actor.tell(command);
    let pong = pong_probe.receive_message();
    writeln!(out, "pong: {} #{}", pong.handler, pong.count)?;
  }

  testkit.stop(&actor);
  writeln!(out, "{}", events.receive_message())?;

  testkit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
