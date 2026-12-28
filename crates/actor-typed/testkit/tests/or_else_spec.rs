// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/OrElseSpec.scala.
//
// Originally there was an `OrElseBehavior` that could compose two behaviors,
// but it was not safe together with `narrow`, so Pekko removed it. The spec
// stays to show how functions can be used for composition.

use std::collections::BTreeMap;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, ReceiveTarget},
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};

#[derive(Clone, Debug)]
enum Ping {
  Ping1(ActorRef<Pong>),
  Ping2(ActorRef<Pong>),
  Ping3(ActorRef<Pong>),
}

#[derive(Debug, PartialEq, Eq)]
struct Pong(i32);

type Counters = BTreeMap<&'static str, i32>;

fn updated(counters: &Counters, key: &'static str) -> Counters {
  let mut updated = counters.clone();
  updated.insert(key, counters.get(key).copied().unwrap_or(0) + 1);
  updated
}

mod composition_with_function {
  use super::{updated, Counters, Ping, Pong};
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

  type Handler = Box<dyn Fn(&Ping) -> Behavior<Ping> + Send + Sync>;

  fn handler(counters: &Counters, key: &'static str, select: fn(&Ping) -> Option<&super::ActorRef<Pong>>) -> Handler {
    let counters = counters.clone();
    Box::new(move |command| match select(command) {
      | Some(reply_to) => {
        let new_counters = updated(&counters, key);
        reply_to.tell(Pong(new_counters[key]));
        ping(new_counters)
      },
      | None => Behaviors::unhandled(),
    })
  }

  // This could be provided as a general purpose utility.
  fn handle(command: &Ping, handlers: &[Handler]) -> Behavior<Ping> {
    match handlers.split_first() {
      | None => Behaviors::unhandled(),
      | Some((head, tail)) => {
        let next = head(command);
        if next.is_unhandled() {
          handle(command, tail)
        } else {
          next
        }
      },
    }
  }

  pub(super) fn ping(counters: Counters) -> Behavior<Ping> {
    let ping_handlers = vec![
      handler(&counters, "ping1", |command| match command {
        | Ping::Ping1(reply_to) => Some(reply_to),
        | _ => None,
      }),
      handler(&counters, "ping2", |command| match command {
        | Ping::Ping2(reply_to) => Some(reply_to),
        | _ => None,
      }),
      handler(&counters, "ping3", |command| match command {
        | Ping::Ping3(reply_to) => Some(reply_to),
        | _ => None,
      }),
    ];
    Behaviors::receive_message(move |command| handle(&command, &ping_handlers))
  }
}

mod composition_with_partial_function {
  use super::{updated, Counters, Ping, Pong};
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

  type PartialHandler = Box<dyn Fn(&Ping) -> Option<Behavior<Ping>> + Send + Sync>;

  fn handler(
    counters: &Counters,
    key: &'static str,
    select: fn(&Ping) -> Option<&super::ActorRef<Pong>>,
  ) -> PartialHandler {
    let counters = counters.clone();
    Box::new(move |command| {
      let reply_to = select(command)?;
      let new_counters = updated(&counters, key);
      reply_to.tell(Pong(new_counters[key]));
      Some(ping(new_counters))
    })
  }

  // This could be provided as a general purpose utility.
  fn handle(command: &Ping, handlers: &[PartialHandler]) -> Behavior<Ping> {
    match handlers.split_first() {
      | None => Behaviors::unhandled(),
      | Some((head, tail)) => head(command).unwrap_or_else(|| handle(command, tail)),
    }
  }

  pub(super) fn ping(counters: Counters) -> Behavior<Ping> {
    let ping_handlers = vec![
      handler(&counters, "ping1", |command| match command {
        | Ping::Ping1(reply_to) => Some(reply_to),
        | _ => None,
      }),
      handler(&counters, "ping2", |command| match command {
        | Ping::Ping2(reply_to) => Some(reply_to),
        | _ => None,
      }),
      handler(&counters, "ping3", |command| match command {
        | Ping::Ping3(reply_to) => Some(reply_to),
        | _ => None,
      }),
    ];
    Behaviors::receive_message(move |command| handle(&command, &ping_handlers))
  }
}

mod composition_with_interceptor {
  use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  use std::sync::Mutex;

  use super::{AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, Ping, Pong, ReceiveTarget};
  use fraktor_actor_typed_kernel::behavior::PartialReceive;
  use fraktor_actor_typed_kernel::context::ActorContext;

  // This is much more useful for independent composition than the original
  // OrElseBehavior, but it has the same type safety problem when combined
  // with narrow.
  struct OrElseInterceptor {
    handlers: Mutex<Vec<Behavior<Ping>>>,
  }

  impl OrElseInterceptor {
    fn new(initial_handlers: Vec<Behavior<Ping>>) -> Self {
      Self { handlers: Mutex::new(initial_handlers) }
    }

    fn handler(&self, index: usize) -> Option<Behavior<Ping>> {
      self.handlers.lock().expect("handlers").get(index).cloned()
    }
  }

  impl BehaviorInterceptor<Ping> for OrElseInterceptor {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Ping>,
      message: Ping,
      target: &ReceiveTarget<'_, Ping>,
    ) -> Result<PartialReceive<Ping>, ActorError> {
      let mut index = 0;
      while let Some(handler) = self.handler(index) {
        let next = handler.interpret_message(ctx, message.clone())?.into_behavior();
        if next.is_unhandled() {
          index += 1;
        } else if !next.is_alive() {
          return Ok(PartialReceive::Handled(next));
        } else {
          let canonical = next.canonicalize(&handler, ctx)?;
          self.handlers.lock().expect("handlers")[index] = canonical;
          return Ok(PartialReceive::Handled(Behaviors::same()));
        }
      }
      target.apply(ctx, message)
    }

    // Could do the same for signals.

    fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
      other.is::<OrElseInterceptor>()
    }
  }

  fn ping1(count: i32) -> Behavior<Ping> {
    Behaviors::receive_message_partial(move |message| match message {
      | Ping::Ping1(reply_to) => {
        let new_count = count + 1;
        reply_to.tell(Pong(new_count));
        // Note that this is nice since it doesn't have to know anything about
        // the shared state (counters Map) as in the other examples, and it
        // can switch to its own new behavior.
        PartialReceive::Handled(ping1(new_count))
      },
      | other => PartialReceive::Unhandled(other),
    })
  }

  fn ping2(count: i32) -> Behavior<Ping> {
    Behaviors::receive_message(move |message| match message {
      | Ping::Ping2(reply_to) => {
        let new_count = count + 1;
        reply_to.tell(Pong(new_count));
        ping2(new_count)
      },
      | _ => Behaviors::unhandled(),
    })
  }

  fn ping3(count: i32) -> Behavior<Ping> {
    Behaviors::receive_message_partial(move |message| match message {
      | Ping::Ping3(reply_to) => {
        let new_count = count + 1;
        reply_to.tell(Pong(new_count));
        PartialReceive::Handled(ping3(new_count))
      },
      | other => PartialReceive::Unhandled(other),
    })
  }

  pub(super) fn ping() -> Behavior<Ping> {
    let handlers = vec![ping1(0), ping2(0), ping3(0)];
    Behaviors::intercept(move || OrElseInterceptor::new(handlers.clone()), Behaviors::empty())
  }
}

fn test_first_matching(behavior: Behavior<Ping>) {
  let inbox = TestInbox::<Pong>::named("reply");
  let mut testkit = BehaviorTestKit::new(behavior);
  testkit.run(Ping::Ping1(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(1));
  testkit.run(Ping::Ping1(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(2));

  testkit.run(Ping::Ping2(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(1));
  testkit.run(Ping::Ping3(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(1));
  testkit.run(Ping::Ping2(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(2));
  testkit.run(Ping::Ping3(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(2));

  testkit.run(Ping::Ping1(inbox.actor_ref().clone()));
  assert_eq!(inbox.receive_message(), Pong(3));
}

// Behavior that is composed must "use first matching function".
#[test]
fn behavior_that_is_composed_must_use_first_matching_function() {
  test_first_matching(composition_with_function::ping(Counters::new()));
}

// Behavior that is composed must "use first matching partial function".
#[test]
fn behavior_that_is_composed_must_use_first_matching_partial_function() {
  test_first_matching(composition_with_partial_function::ping(Counters::new()));
}

// Behavior that is composed must "use first matching behavior via delegating interceptor".
#[test]
fn behavior_that_is_composed_must_use_first_matching_behavior_via_delegating_interceptor() {
  test_first_matching(composition_with_interceptor::ping());
}
