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

//! What a supervised actor does with the messages and signals that waited for
//! its restart, and with a failure inside an unstash.
//!
//! Pekko's `RestartSupervisor` hands them out with `StashBuffer.unstashAll`
//! (`Supervision.scala:407-416`), so `StashSpec.scala:636-710` ("deal with
//! unhandled the same way as normal unhandled", "deal with stop") holds for a
//! restart too. `SupervisionSpec.scala` has no case for it. The backoff runs
//! on a manual clock: every input is in the stash before the restart.

use std::{
  any::Any,
  error::Error,
  fmt,
  panic::panic_any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};

const BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug)]
struct MyError(&'static str);

impl fmt::Display for MyError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for MyError {}

#[derive(Debug)]
struct OtherError;

impl fmt::Display for OtherError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("other")
  }
}

impl Error for OtherError {}

fn manual_kit(name: &str) -> (ActorTestKit, ManualTime) {
  let kit = ActorTestKit::with_setup(name, ManualTime::config());
  let time = ManualTime::from_system(kit.system());
  (kit, time)
}

fn backoff() -> SupervisorStrategy {
  SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0).with_stash_capacity(8).into()
}

/// Fails on `fail`, answers `stopped` to `stop`, leaves `decline` and `take`
/// unhandled with and without giving it back, and reports the rest.
fn worker(seen: ActorRef<String>) -> Behavior<&'static str> {
  Behaviors::try_receive_partial(
    move |_ctx: &mut dyn ActorContext<&'static str>, message: &'static str| match message {
      | "fail" => Err(ActorError::from(MyError("fail"))),
      | "decline" => Ok(PartialReceive::Unhandled(message)),
      | "take" => Ok(PartialReceive::Handled(Behaviors::unhandled())),
      | _ => {
        seen.tell(message.to_string());
        Ok(PartialReceive::Handled(if message == "stop" { Behaviors::stopped() } else { Behaviors::same() }))
      },
    },
  )
}

#[test]
fn a_restart_sends_the_rest_of_its_stash_to_dead_letters_when_a_stashed_message_stops_the_actor() {
  let (kit, time) = manual_kit("restart-stash-stop");
  let seen = kit.create_test_probe::<String>();
  let dead_letters = kit.create_dead_letter_probe();
  let actor = kit.spawn(worker(seen.actor_ref().clone()).on_failure::<MyError>(backoff()));

  for message in ["fail", "stop", "second", "third"] {
    actor.tell(message);
  }
  time.time_passes(BACKOFF);

  seen.expect_message("stop".to_string());
  for expected in ["second", "third"] {
    let letter = dead_letters.receive_message();
    assert_eq!(letter.with_message(|message: &&'static str| *message), Some(expected));
    assert_eq!(&letter.recipient().path(), actor.path());
  }
  seen.expect_terminated(&actor);
  dead_letters.expect_no_message();
  seen.expect_no_message();
}

#[test]
fn a_restart_sends_its_whole_stash_to_dead_letters_when_the_behavior_starts_as_stopped() {
  let (kit, time) = manual_kit("restart-stash-stopped-start");
  let seen = kit.create_test_probe::<String>();
  let dead_letters = kit.create_dead_letter_probe();
  let starts = AtomicUsize::new(0);
  let seen_ref = seen.actor_ref().clone();
  let actor = kit.spawn(
    Behaviors::setup(move |_ctx| match starts.fetch_add(1, Ordering::SeqCst) {
      | 0 => worker(seen_ref.clone()),
      | _ => Behaviors::stopped(),
    })
    .on_failure::<MyError>(backoff()),
  );

  for message in ["fail", "first", "second"] {
    actor.tell(message);
  }
  time.time_passes(BACKOFF);

  for expected in ["first", "second"] {
    let letter = dead_letters.receive_message();
    assert_eq!(letter.with_message(|message: &&'static str| *message), Some(expected));
  }
  seen.expect_terminated(&actor);
  dead_letters.expect_no_message();
}

/// Passes every message on.
struct PassOn;

impl BehaviorInterceptor<&'static str> for PassOn {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    message: &'static str,
    target: &ReceiveTarget<'_, &'static str>,
  ) -> Result<PartialReceive<&'static str>, ActorError> {
    target.apply(ctx, message)
  }
}

#[test]
fn a_restart_sends_its_whole_stash_to_dead_letters_when_an_intercepted_behavior_starts_as_stopped() {
  // `InterceptorImpl.preStart` starts the behavior below it (`InterceptorImpl.scala:82-85`),
  // and `deduplicate` returns one that is not alive without the interceptor (`:106-110`).
  type Stopped = fn() -> Behavior<&'static str>;
  let stopped: [(&str, Stopped); 4] = [
    ("direct", || Behaviors::intercept(|| PassOn, Behaviors::stopped())),
    ("setup", || Behaviors::intercept(|| PassOn, Behaviors::setup(|_ctx| Behaviors::stopped()))),
    ("twice", || {
      let inner = Behaviors::intercept(|| StrToAny, Behaviors::setup(|_ctx| Behaviors::stopped()));
      Behaviors::intercept(|| PassOn, inner)
    }),
    ("supervised", || {
      let inner = Behaviors::setup(|_ctx| Behaviors::stopped()).on_failure::<OtherError>(SupervisorStrategy::restart());
      Behaviors::intercept(|| PassOn, inner)
    }),
  ];
  for (name, stopped) in stopped {
    let (kit, time) = manual_kit(&format!("restart-stash-intercepted-{name}"));
    let seen = kit.create_test_probe::<String>();
    let dead_letters = kit.create_dead_letter_probe();
    let starts = AtomicUsize::new(0);
    let seen_ref = seen.actor_ref().clone();
    let actor = kit.spawn(
      Behaviors::setup(move |_ctx| match starts.fetch_add(1, Ordering::SeqCst) {
        | 0 => worker(seen_ref.clone()),
        | _ => stopped(),
      })
      .on_failure::<MyError>(backoff()),
    );

    for message in ["fail", "first", "second"] {
      actor.tell(message);
    }
    time.time_passes(BACKOFF);

    for expected in ["first", "second"] {
      let letter = dead_letters.receive_message();
      assert_eq!(letter.with_message(|message: &&'static str| *message), Some(expected), "{name}");
    }
    seen.expect_terminated(&actor);
    dead_letters.expect_no_message();
  }
}

#[test]
fn a_restart_publishes_the_stashed_messages_the_behavior_leaves_unhandled() {
  let (kit, time) = manual_kit("restart-stash-unhandled");
  let seen = kit.create_test_probe::<String>();
  let unhandled = kit.create_unhandled_message_probe();
  let actor = kit.spawn(worker(seen.actor_ref().clone()).on_failure::<MyError>(backoff()));

  for message in ["fail", "decline", "take", "after"] {
    actor.tell(message);
  }
  time.time_passes(BACKOFF);

  // A message given back is in the event. The behavior took the other one by
  // value, so its event has no payload, as outside a stash.
  assert_eq!(unhandled.receive_message().with_message(|message: &&'static str| *message), Some("decline"));
  assert_eq!(unhandled.receive_message().with_message(|message: &&'static str| *message), None);
  seen.expect_message("after".to_string());
  unhandled.expect_no_message();
}

/// Hands each `&'static str` on as `Any`, so the behavior below it also takes
/// the messages of other types that reach it past a supervisor.
struct StrToAny;

impl BehaviorInterceptor<&'static str, Box<dyn Any + Send>> for StrToAny {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    message: &'static str,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
    target.apply(ctx, Box::new(message))
  }
}

#[test]
fn a_restart_accounts_for_the_stashed_messages_of_another_type() {
  let (kit, time) = manual_kit("restart-stash-bypassed");
  let watcher = kit.create_test_probe::<()>();
  let unhandled = kit.create_unhandled_message_probe();
  let dead_letters = kit.create_dead_letter_probe();
  let inner =
    Behaviors::try_receive_partial(|_ctx, message: Box<dyn Any + Send>| match message.downcast_ref::<&'static str>() {
      | Some(&"fail") => Err(ActorError::from(MyError("fail"))),
      | Some(_) => Ok(PartialReceive::Handled(Behaviors::stopped())),
      | None => Ok(PartialReceive::Unhandled(message)),
    });
  let actor = kit.spawn(Behaviors::intercept(|| StrToAny, inner).on_failure::<MyError>(backoff()));

  actor.tell("fail");
  actor.unsafe_upcast::<u32>().tell(1);
  actor.tell("stop");
  actor.unsafe_upcast::<u32>().tell(2);
  time.time_passes(BACKOFF);

  // The interceptor took the message by value, so the event has no payload.
  unhandled.receive_message();
  assert_eq!(dead_letters.receive_message().with_message(|message: &u32| *message), Some(2));
  watcher.expect_terminated(&actor);
}

#[test]
fn a_restart_sends_a_stashed_signal_to_dead_letters_when_the_actor_stops() {
  let (kit, time) = manual_kit("restart-stash-signal");
  let seen = kit.create_test_probe::<String>();
  let dead_letters = kit.create_dead_letter_probe();
  let watched = kit.spawn(Behaviors::receive(|_ctx, _message: ()| Behaviors::stopped()));
  let target = watched.clone();
  let seen_ref = seen.actor_ref().clone();
  let actor = kit.spawn(
    Behaviors::setup(move |ctx| {
      ctx.watch(&target);
      worker(seen_ref.clone())
    })
    .on_failure::<MyError>(backoff()),
  );

  actor.tell("fail");
  actor.tell("stop");
  watched.tell(());
  seen.expect_terminated(&watched);
  time.time_passes(BACKOFF);

  let letter = dead_letters.receive_message();
  assert_eq!(letter.with_message(|signal: &Signal| signal.terminated().is_some()), Some(true));
  seen.expect_message("stop".to_string());
  seen.expect_terminated(&actor);
}

/// Reports the signals it is sent under its `name`, unstashes `stash` into a
/// `nested` behavior on `unstash`, and fails with `OtherError` on any other
/// message.
fn signalling(
  name: &'static str,
  stash: Option<StashBuffer<&'static str>>,
  seen: ActorRef<String>,
) -> Behavior<&'static str> {
  let on_signal = seen.clone();
  Behaviors::try_receive_with_signal(
    move |ctx: &mut dyn ActorContext<&'static str>, message: &'static str| match (message, &stash) {
      | ("unstash", Some(stash)) => {
        stash.stash("fail-other");
        Ok(stash.unstash_all(ctx, signalling("nested", None, seen.clone())))
      },
      | ("become", _) => Ok(signalling("replaced", stash.clone(), seen.clone())),
      | ("fail", _) => Err(ActorError::from(MyError("fail"))),
      | _ => Err(ActorError::from(OtherError)),
    },
    move |_ctx, signal: &Signal| {
      match signal {
        | Signal::PreRestart => on_signal.tell(format!("{name}:pre-restart")),
        | Signal::PostStop => on_signal.tell(format!("{name}:post-stop")),
        | _ => {},
      }
      Ok(Behaviors::same())
    },
  )
}

#[test]
fn a_stashed_message_that_fails_past_the_supervisor_signals_post_stop_to_the_behavior_that_failed() {
  // `StashBufferImpl.scala:211` wraps the failure with the behavior that
  // failed, which `ActorAdapter.scala:156-159` installs before it stops.
  let (kit, time) = manual_kit("restart-stash-post-stop");
  let seen = kit.create_test_probe::<String>();
  let actor = kit.spawn(signalling("initial", None, seen.actor_ref().clone()).on_failure::<MyError>(backoff()));

  for message in ["fail", "become", "fail-other"] {
    actor.tell(message);
  }
  seen.expect_message("initial:pre-restart".to_string());
  time.time_passes(BACKOFF);

  seen.expect_message("replaced:post-stop".to_string());
  seen.expect_terminated(&actor);
}

#[test]
fn a_stashed_message_that_fails_in_its_own_unstash_signals_pre_restart_to_the_behavior_that_took_it() {
  // The outer `UnstashException` carries the behavior the supervisor's own
  // unstash ran (`Supervision.scala:418-422`).
  let (kit, time) = manual_kit("restart-stash-nested");
  let seen = kit.create_test_probe::<String>();
  let seen_ref = seen.actor_ref().clone();
  let actor = kit.spawn(
    Behaviors::with_stash(4, move |stash| signalling("initial", Some(stash), seen_ref.clone()))
      .on_failure_any(backoff()),
  );

  for message in ["fail", "become", "unstash"] {
    actor.tell(message);
  }
  seen.expect_message("initial:pre-restart".to_string());
  time.time_passes(BACKOFF);

  seen.expect_message("replaced:pre-restart".to_string());
}

/// How a behavior hands its stash out.
type Unstash =
  fn(&StashBuffer<&'static str>, &mut dyn ActorContext<&'static str>, Behavior<&'static str>) -> Behavior<&'static str>;

const UNSTASHES: [(&str, Unstash); 2] = [
  ("unstash_all", |stash, ctx, behavior| stash.unstash_all(ctx, behavior)),
  ("unstash", |stash, ctx, behavior| stash.unstash(ctx, behavior, 1, |message| message)),
];

/// Reports each start, and on `unstash` hands a stashed message to a behavior
/// that fails with `MyError`.
fn failing_unstash(unstash: Unstash, seen: ActorRef<String>) -> Behavior<&'static str> {
  let starts = Arc::new(AtomicUsize::new(0));
  Behaviors::with_stash(4, move |stash| {
    let start = starts.fetch_add(1, Ordering::SeqCst) + 1;
    seen.tell(format!("start-{start}"));
    Behaviors::receive(move |ctx, message: &'static str| {
      if message == "unstash" {
        stash.stash("boom");
        return unstash(&stash, ctx, Behaviors::try_receive(|_ctx, message| Err(ActorError::from(MyError(message)))));
      }
      Behaviors::same()
    })
  })
}

#[test]
fn a_supervisor_matches_the_type_of_a_failure_inside_an_unstash() {
  // `Supervision.scala:78-79` matches the cause of the `UnstashException`.
  for (name, unstash) in UNSTASHES {
    let kit = ActorTestKit::new(&format!("supervised-{}", name.replace('_', "-")));
    let seen = kit.create_test_probe::<String>();
    let actor = kit
      .spawn(failing_unstash(unstash, seen.actor_ref().clone()).on_failure::<MyError>(SupervisorStrategy::restart()));
    seen.expect_message("start-1".to_string());
    actor.tell("unstash");
    assert_eq!(seen.receive_message(), "start-2", "{name}");
  }
}

#[test]
fn a_parent_sees_the_type_of_a_failure_inside_an_unstash() {
  // `ActorAdapter.scala:156-159` rethrows the cause of the `UnstashException`.
  for (name, unstash) in UNSTASHES {
    let kit = ActorTestKit::new(&format!("unsupervised-{}", name.replace('_', "-")));
    let seen = kit.create_test_probe::<String>();
    let report = seen.actor_ref().clone();
    kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let child = ctx.spawn_anonymous(failing_unstash(unstash, report.clone()));
      ctx.watch(&child);
      child.tell("unstash");
      let report = report.clone();
      Behaviors::receive_signal(move |_ctx, signal| {
        if let Signal::ChildFailed(failed) = signal {
          report.tell(format!("{}:{}", failed.cause().is::<MyError>(), failed.cause().message().unwrap_or_default()));
        }
        Behaviors::same()
      })
    }));
    seen.expect_message("start-1".to_string());
    assert_eq!(seen.receive_message(), "true:boom", "{name}");
  }
}

/// Panics with `value` for the message `boom`.
fn panicking<V: Clone + Send + Sync + 'static>(value: V) -> Behavior<&'static str> {
  Behaviors::receive_message(move |_message| panic_any(value.clone()))
}

/// What the parent of `child` sees of the failure of `child`: the text, the
/// name of the type, and whether it is a `V`.
fn failure_seen_by_the_parent<V: 'static>(
  name: &str,
  child: Behavior<&'static str>,
  message: &'static str,
) -> (Option<String>, Option<&'static str>, bool) {
  let kit = ActorTestKit::new(name);
  let seen = kit.create_test_probe();
  let report = seen.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let child = ctx.spawn_anonymous(child.clone());
    ctx.watch(&child);
    child.tell(message);
    let report = report.clone();
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        let cause = failed.cause();
        report.tell((cause.message().map(str::to_owned), cause.cause_type(), cause.is::<V>()));
      }
      Behaviors::same()
    })
  }));
  seen.receive_message()
}

/// The parent sees the same failure when `value` is thrown inside an unstash.
fn assert_unstash_keeps_the_panic<V: Clone + Send + Sync + 'static>(value: V, text: Option<&str>) {
  let direct = failure_seen_by_the_parent::<V>("direct", panicking(value.clone()), "boom");
  assert_eq!((direct.0.as_deref(), direct.2), (text, true), "a panic outside an unstash");
  for (name, unstash) in UNSTASHES {
    let value = value.clone();
    let child = Behaviors::with_stash(1, move |stash: StashBuffer<&'static str>| {
      let value = value.clone();
      Behaviors::receive(move |ctx, _message| {
        stash.stash("boom");
        unstash(&stash, ctx, panicking(value.clone()))
      })
    });
    let unstashed = failure_seen_by_the_parent::<V>(&name.replace('_', "-"), child, "unstash");
    assert_eq!(unstashed, direct, "{name}");
  }
}

// `ActorAdapter.scala:158-159` throws the cause of the `UnstashException`, so
// the parent sees the exception that the behavior threw.
#[test]
fn a_parent_sees_the_same_panic_inside_and_outside_an_unstash() {
  #[derive(Clone)]
  struct Unlisted;
  assert_unstash_keeps_the_panic(Unlisted, None);
  assert_unstash_keeps_the_panic("text", Some("text"));
  assert_unstash_keeps_the_panic(TestException::new("described"), Some("described"));
}

/// Reports each start, and hands `inner` a stashed message on `unstash`.
fn unstash_into(inner: Behavior<&'static str>, seen: ActorRef<String>) -> Behavior<&'static str> {
  let starts = Arc::new(AtomicUsize::new(0));
  Behaviors::with_stash(4, move |stash| {
    seen.tell(format!("start-{}", starts.fetch_add(1, Ordering::SeqCst) + 1));
    let inner = inner.clone();
    Behaviors::receive(move |ctx, message: &'static str| match message {
      | "unstash" => {
        stash.stash("unstash");
        stash.unstash_all(ctx, inner.clone())
      },
      | _ => Behaviors::same(),
    })
  })
}

/// Fails two unstashes deep: with an error of the behavior, or with a panic.
fn two_unstashes_deep(panics: bool, seen: ActorRef<String>) -> Behavior<&'static str> {
  let fails = Behaviors::try_receive(move |_ctx: &mut dyn ActorContext<&'static str>, _message| {
    if panics {
      panic_any(MyError("boom"));
    }
    Err(ActorError::from(MyError("boom")))
  });
  unstash_into(unstash_into(fails, seen.clone()), seen)
}

/// Runs `child` under a parent that reports the cause it sees, and sends it
/// `messages`.
fn spawn_reporting(
  kit: &ActorTestKit,
  child: Behavior<&'static str>,
  messages: &'static [&'static str],
  seen: ActorRef<String>,
) {
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let actor = ctx.spawn_anonymous(child.clone());
    ctx.watch(&actor);
    for message in messages {
      actor.tell(message);
    }
    let seen = seen.clone();
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        seen.tell(format!("{}:{}", failed.cause().is::<MyError>(), failed.cause().message().unwrap_or_default()));
      }
      Behaviors::same()
    })
  }));
}

/// The text of a failure with `MyError("boom")` inside the layer of an unstash.
fn assert_shows_the_inner_layer(report: &str, name: &str) {
  assert!(report.starts_with("false:[") && report.contains("] when unstashing in ["), "{name}: {report}");
}

#[test]
fn a_supervisor_and_the_parent_see_the_inner_layer_of_a_failure_two_unstashes_deep() {
  // Each unstash adds an `UnstashException` (`StashBufferImpl.scala:204-211`);
  // `Supervision.scala:78-79` and `ActorAdapter.scala:156-166` look below one.
  for (name, panics) in [("error", false), ("panic", true)] {
    let kit = ActorTestKit::new(&format!("nested-unstash-{name}"));
    let seen = kit.create_test_probe::<String>();
    let child = two_unstashes_deep(panics, seen.actor_ref().clone());
    spawn_reporting(
      &kit,
      child.on_failure::<MyError>(SupervisorStrategy::restart()),
      &["unstash"],
      seen.actor_ref().clone(),
    );
    seen.expect_message("start-1".to_string());
    seen.expect_message("start-1".to_string());
    assert_shows_the_inner_layer(&seen.receive_message(), name);
  }
}

#[test]
fn a_supervisor_of_every_failure_restarts_after_one_two_unstashes_deep() {
  let kit = ActorTestKit::new("nested-unstash-any");
  let seen = kit.create_test_probe::<String>();
  let actor =
    kit.spawn(two_unstashes_deep(false, seen.actor_ref().clone()).on_failure_any(SupervisorStrategy::restart()));
  seen.expect_message("start-1".to_string());
  actor.tell("unstash");
  seen.expect_message("start-1".to_string());
  seen.expect_message("start-2".to_string());
}

#[test]
fn a_stashed_message_that_fails_in_its_own_unstash_during_a_restart_hides_its_type() {
  // The hand-out of the restart is an unstash as well (`Supervision.scala:407-416`).
  let (kit, time) = manual_kit("restart-stash-hidden-type");
  let seen = kit.create_test_probe::<String>();
  let child = Behaviors::with_stash(4, |stash| {
    Behaviors::try_receive(move |ctx: &mut dyn ActorContext<&'static str>, message: &'static str| {
      if message == "fail" {
        return Err(ActorError::from(MyError("boom")));
      }
      stash.stash("boom");
      let fails = Behaviors::try_receive(|_ctx: &mut dyn ActorContext<&'static str>, message| {
        Err(ActorError::from(MyError(message)))
      });
      Ok(stash.unstash_all(ctx, fails))
    })
  });
  spawn_reporting(&kit, child.on_failure::<MyError>(backoff()), &["fail", "unstash"], seen.actor_ref().clone());
  time.time_passes(Duration::ZERO);
  time.time_passes(BACKOFF);
  assert_shows_the_inner_layer(&seen.receive_message(), "restart");
}
