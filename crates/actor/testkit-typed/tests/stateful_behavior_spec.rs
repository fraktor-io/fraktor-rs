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

//! Mutable behavior lifecycle (BehaviorSpec.scala:468-504, SupervisionSpec.scala:1534-1555).

use std::{cell::Cell, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, Behaviors, DeathPactException, MessageAdaptionFailure, ReentrantBehaviorBorrowError, Signal,
    SupervisorStrategy, Terminated,
  },
  context::WrongActorContextError,
  routing::Routers,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
  logging_test_kit::LoggingTestKit,
  ManualTime, TestError,
};

fn counters() -> [Behavior<ActorRef<u32>>; 8] {
  let inc = |state: &mut Cell<u32>, reply: ActorRef<u32>| {
    state.set(state.get() + 1);
    reply.tell(state.get());
  };
  [
    Behaviors::receive_mut(Cell::new(0), move |s, _, m| {
      inc(s, m);
      Behaviors::same()
    }),
    Behaviors::try_receive_mut(Cell::new(0), move |s, _, m| {
      inc(s, m);
      Ok(Behaviors::same())
    }),
    Behaviors::receive_mut_with_signal(
      Cell::new(0),
      move |s, _, m| {
        inc(s, m);
        Behaviors::same()
      },
      |_, _, _| Behaviors::unhandled(),
    ),
    Behaviors::try_receive_mut_with_signal(
      Cell::new(0),
      move |s, _, m| {
        inc(s, m);
        Ok(Behaviors::same())
      },
      |_, _, _| Ok(Behaviors::unhandled()),
    ),
    Behaviors::receive_mut_message(Cell::new(0), move |s, m| {
      inc(s, m);
      Behaviors::same()
    }),
    Behaviors::try_receive_mut_message(Cell::new(0), move |s, m| {
      inc(s, m);
      Ok(Behaviors::same())
    }),
    Behaviors::receive_mut_message_with_same(Cell::new(0), inc),
    Behaviors::try_receive_mut_message_with_same(Cell::new(0), move |s, m| {
      inc(s, m);
      Ok(())
    }),
  ]
}

#[test]
fn every_constructor_keeps_non_sync_state_across_deliveries() {
  let kit = ActorTestKit::new("MutableCounters");
  let probe = kit.create_test_probe::<u32>();
  for behavior in counters() {
    let actor = kit.spawn(behavior);
    for expected in 1..=2 {
      actor.tell(probe.actor_ref().clone());
      assert_eq!(probe.receive_message(), expected);
    }
  }
  let inbox = TestInbox::<u32>::new();
  for behavior in counters() {
    let mut sync = BehaviorTestKit::new(behavior);
    sync.run(inbox.actor_ref().clone());
    sync.run(inbox.actor_ref().clone());
    assert_eq!(inbox.receive_all(), [1, 2]);
  }
}

#[test]
fn default_and_declined_signals_preserve_adaptation_failure_and_death_pact() {
  for behavior in counters() {
    let cause = ActorError::from(TestError::new("adapter"));
    let failed = Signal::MessageAdaptionFailure(MessageAdaptionFailure::new(cause.clone()));
    let error = BehaviorTestKit::new(behavior).try_signal(&failed).unwrap_err();
    assert!(error.same_instance(&cause));
  }
  for behavior in counters() {
    let terminated = Signal::Terminated(Terminated::new(TestInbox::<()>::new().actor_ref()));
    let error = BehaviorTestKit::new(behavior).try_signal(&terminated).unwrap_err();
    assert!(error.is::<DeathPactException>());
  }
}

#[test]
fn unhandled_keeps_mutations_until_transition_to_a_functional_behavior() {
  let kit = ActorTestKit::new("MutableUnhandled");
  let events = kit.create_unhandled_message_probe();
  let seen = kit.create_test_probe::<u32>();
  let reply = seen.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_mut_message(0, move |count, value: u32| {
    *count += value;
    if value == 1 {
      return Behaviors::unhandled();
    }
    reply.tell(*count);
    let next = reply.clone();
    Behaviors::receive_message_with_same(move |value| next.tell(value))
  }));
  actor.tell(1);
  events.receive_message();
  actor.tell(2);
  actor.tell(4);
  assert_eq!(seen.receive_message(), 3);
  assert_eq!(seen.receive_message(), 4);
}

#[test]
fn post_stop_reads_the_final_state_before_the_callback() {
  let kit = ActorTestKit::new("MutableStopping");
  let seen = kit.create_test_probe::<u32>();
  for callback in [false, true] {
    let after = seen.actor_ref().clone();
    let signal = after.clone();
    let actor = kit.spawn(Behaviors::receive_mut_with_signal(
      0,
      move |count, _, value: u32| {
        *count += value;
        if callback {
          let after = after.clone();
          Behaviors::stopped_with_post_stop(move || after.tell(99))
        } else {
          Behaviors::stopped()
        }
      },
      move |count, _, event| {
        if matches!(event, Signal::PostStop) {
          signal.tell(*count);
        }
        Behaviors::same()
      },
    ));
    actor.tell(7);
    assert_eq!(seen.receive_message(), 7);
    if callback {
      assert_eq!(seen.receive_message(), 99);
    }
    seen.expect_terminated(&actor);
  }
}

#[test]
fn synchronous_unstash_rejects_reentry_and_deferred_unstash_drains_in_order() {
  let kit = ActorTestKit::new("MutableStash");
  let probe = kit.create_test_probe::<u32>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::try_receive_mut(0, move |state, ctx, value: u32| {
    if value == 0 {
      let stash = StashBuffer::new(2);
      stash.stash(99);
      let nested = stash.try_unstash_all(ctx, Behaviors::same()).unwrap_err();
      assert!(nested.cause().unwrap().is::<ReentrantBehaviorBorrowError>());
      assert!(ctx.current_behavior().interpret_message(ctx, 99).unwrap_err().is::<ReentrantBehaviorBorrowError>());
      *state = 10;
      stash.stash(1);
      stash.stash(2);
      return Ok(Behaviors::try_setup(move |ctx| stash.try_unstash_all(ctx, Behaviors::same())));
    }
    *state += value;
    reply.tell(*state);
    Ok(Behaviors::same())
  }));
  actor.tell(0);
  actor.tell(4);
  for expected in [11, 13, 17] {
    assert_eq!(probe.receive_message(), expected);
  }
}

#[test]
fn messages_and_signals_exclude_each_other_and_share_the_same_state() {
  let inbox = TestInbox::new();
  let reply = inbox.actor_ref().clone();
  let mut kit = BehaviorTestKit::new(Behaviors::receive_mut_with_signal(
    0,
    move |count, ctx, value: u32| {
      let busy = ctx.current_behavior().interpret_signal(ctx, &Signal::PreRestart).unwrap_err();
      assert!(busy.is::<ReentrantBehaviorBorrowError>());
      *count += value;
      reply.tell(*count);
      Behaviors::same()
    },
    |count, ctx, _| {
      let busy = ctx.current_behavior().interpret_message(ctx, 99).unwrap_err();
      assert!(busy.is::<ReentrantBehaviorBorrowError>());
      *count *= 2;
      Behaviors::same()
    },
  ));
  kit.run(3);
  kit.signal(&Signal::PreRestart);
  kit.run(1);
  assert_eq!(inbox.receive_all(), [3, 7]);
}

#[test]
#[should_panic(expected = "Behaviors::setup")]
fn supervision_requires_a_factory() {
  let behavior = Behaviors::receive_mut_message_with_same((), |_, ()| {});
  drop(Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::restart()));
}

fn failing_counter(reply: ActorRef<(&'static str, u32)>) -> Behavior<i32> {
  Behaviors::setup(move |_| {
    let messages = reply.clone();
    let signals = reply.clone();
    Behaviors::try_receive_mut_with_signal(
      0,
      move |count, _, value: i32| {
        *count += 1;
        match value {
          | -1 => return Err(TestError::new("failed").into()),
          | -2 => panic!("failed"),
          | _ => messages.tell(("count", *count)),
        }
        Ok(Behaviors::same())
      },
      move |count, _, signal| {
        match signal {
          | Signal::PreRestart => signals.tell(("restart", *count)),
          | Signal::PostStop => signals.tell(("stop", *count)),
          | _ => return Ok(Behaviors::unhandled()),
        }
        Ok(Behaviors::same())
      },
    )
  })
}

#[test]
fn resume_retains_mutation_and_restart_recreates_state_after_pre_restart() {
  let kit = ActorTestKit::new("MutableSupervision");
  let seen = kit.create_test_probe();
  for failure in [-1, -2] {
    for restart in [false, true] {
      let strategy = if restart { SupervisorStrategy::restart().into() } else { SupervisorStrategy::resume() };
      let actor = kit.spawn(Behaviors::supervise(failing_counter(seen.actor_ref().clone())).on_failure_any(strategy));
      actor.tell(0);
      actor.tell(failure);
      actor.tell(0);
      assert_eq!(seen.receive_message(), ("count", 1));
      if restart {
        assert_eq!(seen.receive_message(), ("restart", 2));
      }
      assert_eq!(seen.receive_message(), ("count", if restart { 1 } else { 3 }));
    }
  }
}

#[test]
fn stop_and_unhandled_failures_report_mutated_state_in_post_stop() {
  let kit = ActorTestKit::new("MutableFailure");
  let seen = kit.create_test_probe();
  for supervised in [false, true] {
    let behavior = failing_counter(seen.actor_ref().clone());
    let actor = kit.spawn(if supervised {
      Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::stop())
    } else {
      behavior
    });
    actor.tell(-1);
    assert_eq!(seen.receive_message(), ("stop", 1));
    seen.expect_terminated(&actor);
  }
}

#[test]
fn mismatch_fails_before_the_handler_and_backoff_restarts_with_fresh_state() {
  let kit = ActorTestKit::with_setup("MutableBackoff", ManualTime::config());
  let time = ManualTime::from_system(kit.system());
  let seen = kit.create_test_probe();
  let delay = Duration::from_millis(100);
  let strategy = SupervisorStrategy::restart_with_backoff(delay, delay, 0.0);
  let actor = kit.spawn(Behaviors::supervise(failing_counter(seen.actor_ref().clone())).on_failure_any(strategy));
  actor.tell(0);
  actor.unsafe_upcast::<u64>().tell(5);
  time.time_passes(Duration::ZERO);
  assert_eq!(seen.receive_message(), ("count", 1));
  assert_eq!(seen.receive_message(), ("restart", 1));
  time.time_passes(delay);
  actor.tell(0);
  assert_eq!(seen.receive_message(), ("count", 1));
}

#[test]
fn a_signal_binds_the_instance_even_without_a_signal_handler() {
  let shared = Behaviors::receive_mut_message_with_same(0, |n, m: u32| *n += m);
  let mut first = BehaviorTestKit::named(shared.clone(), "owner");
  let mut second = BehaviorTestKit::named(shared, "other");
  first.try_signal(&Signal::PreRestart).unwrap();
  let rejected = second.try_run(1).expect_err("a signal already bound the instance to the first actor");
  assert!(rejected.is::<WrongActorContextError>());
  first.try_run(2).unwrap();
}

#[test]
fn a_new_incarnation_with_the_same_path_cannot_take_over_the_instance() {
  let shared = Behaviors::receive_mut_message_with_same((), |_, ()| {});
  let mut owner = BehaviorTestKit::named(shared.clone(), "same-name");
  owner.run(());
  let mut replacement = BehaviorTestKit::named(shared, "same-name");
  let error = replacement.try_signal(&Signal::PostStop).unwrap_err();
  assert!(error.is::<WrongActorContextError>());
}

#[test]
fn a_pool_cannot_share_a_mutable_instance_between_routees() {
  let kit = ActorTestKit::new("MutablePool");
  let seen = kit.create_test_probe::<u32>();
  let reply = seen.actor_ref().clone();
  let shared = Behaviors::receive_mut(0, move |count, _, increment: u32| {
    *count += increment;
    reply.tell(*count);
    Behaviors::same()
  });
  let pool = kit.spawn(Routers::pool(2, shared).into());
  pool.tell(1);
  assert_eq!(seen.receive_message(), 1);
  LoggingTestKit::error_cause::<WrongActorContextError>().with_occurrences(2).expect(kit.system(), || {
    pool.tell(10);
  });
  pool.tell(1);
  assert_eq!(seen.receive_message(), 2);
}
