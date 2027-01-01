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

//! `PreRestart` and `PostStop` go to the behavior of the failure at hand, also
//! when unstashes nest or when another failure takes the place of that of an
//! unstash (#4063).
//!
//! Each unstash throws its own `UnstashException` with the behavior that it ran
//! (`StashBufferImpl.scala:204-212`). A supervisor takes the behavior of the
//! exception that reaches it (`Supervision.scala:173-182, 317-334`), and
//! `ActorAdapter` installs one only for an `UnstashException`
//! (`ActorAdapter.scala:156-166`). Pekko's `SupervisionSpec` and `StashSpec`
//! have no case for either.

use std::{
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  sync::{mpsc, Arc, Weak},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{behavior_test_kit::BehaviorTestKit, TestError};

use crate::unstash_pre_restart_failure_test::{backoff, restart, tell, Events, Running, Text, BACKOFF};

const RESTART_LOGGED: &str = "Supervisor RestartSupervisor saw failure: boom";
const RESUME_LOGGED: &str = "Supervisor ResumeSupervisor saw failure: boom";
const STOP_LOGGED: &str = "Supervisor StopSupervisor saw failure: boom";
const NOTHING: [&str; 0] = [];
const NO_VALUES: [bool; 0] = [];

type Context<'a, T> = &'a mut dyn ActorContext<T>;
type Next<T> = Result<Behavior<T>, ActorError>;

fn failure(text: &str) -> ActorError {
  ActorError::from(TestError::new(text))
}

/// Hands each message but `ping` to `receive`, and tells its last signal and each `ping`.
fn named(
  name: &'static str,
  events: &Events,
  receive: impl Fn(Context<'_, &'static str>, &'static str) -> Next<&'static str> + Send + Sync + 'static,
) -> Behavior<&'static str> {
  let (taken, signalled) = (events.clone(), events.clone());
  Behaviors::try_receive_with_signal(
    move |ctx: Context<'_, &'static str>, message: &'static str| {
      if message == "ping" {
        tell(&taken, &format!("{name} took ping"));
        return Ok(Behaviors::same());
      }
      receive(ctx, message)
    },
    move |_ctx, signal: &Signal| {
      match signal {
        | Signal::PreRestart => tell(&signalled, &format!("{name} got PreRestart")),
        | Signal::PostStop => tell(&signalled, &format!("{name} got PostStop")),
        | _ => {},
      }
      Ok(Behaviors::same())
    },
  )
}

/// Hands `message` with an unstash to `inner`.
fn unstash<T: Clone + Send + 'static>(ctx: Context<'_, T>, message: T, inner: &Behavior<T>) -> Next<T> {
  let stash = StashBuffer::new(1);
  stash.stash(message);
  stash.try_unstash_all(ctx, inner.clone())
}

/// Fails at every message but `ping`.
fn unstashed(events: &Events) -> Behavior<&'static str> {
  named("unstashed", events, |_ctx, message| Err(failure(message)))
}

/// Hands each message but `ping` with an unstash to `inner`.
fn handing_to(name: &'static str, events: &Events, inner: Behavior<&'static str>) -> Behavior<&'static str> {
  named(name, events, move |ctx, message| unstash(ctx, message, &inner))
}

/// A behavior that unstashes into one that fails.
fn caller(events: &Events) -> Behavior<&'static str> {
  handing_to("caller", events, unstashed(events))
}

/// Tells that `behavior` has started, as [`Running`] expects it.
fn started<T: Send + 'static>(events: &Events, behavior: Behavior<T>) -> Behavior<T> {
  let events = events.clone();
  Behaviors::setup(move |_ctx| {
    tell(&events, "started");
    behavior.clone()
  })
}

fn supervised<T: Clone + Send + 'static>(
  behavior: Behavior<T>,
  strategy: impl Into<SupervisorStrategy>,
) -> Behavior<T> {
  behavior.on_failure::<TestError>(strategy)
}

/// An actor whose behavior `owner` hands each message with an unstash to `inner`.
fn running_inside(name: &str, inner: impl FnOnce(&Events) -> Behavior<&'static str>) -> Running<&'static str> {
  Running::start(name, |events| started(&events, handing_to("owner", &events, inner(&events))))
}

#[test]
fn a_restart_inside_an_outer_unstash_signals_the_behavior_of_the_inner_one() {
  let running = running_inside("unstash-restart-inside", |events| supervised(caller(events), restart()));
  assert_eq!(running.after_message("boom"), [RESTART_LOGGED, "unstashed got PreRestart"]);
  assert_eq!(running.after_message("ping"), ["caller took ping"]);
}

#[test]
fn a_backoff_inside_an_outer_unstash_signals_the_behavior_of_the_inner_one() {
  let running = running_inside("unstash-backoff-inside", |events| supervised(caller(events), backoff()));
  let logged = "Supervisor RestartSupervisor saw failure [1]: boom";
  assert_eq!(running.after_message("boom"), [logged, "unstashed got PreRestart"]);
  assert_eq!(running.after(BACKOFF), NOTHING);
  assert_eq!(running.after_message("ping"), ["caller took ping"]);
}

/// An interceptor that changes the message type lies between the supervisor and the inner unstash.
#[test]
fn a_restart_inside_an_outer_unstash_signals_across_message_types() {
  let running = Running::start("unstash-restart-inside-types", |events| {
    let inner = supervised(caller(&events).transform_messages(|message: Text| Some(message.0)), restart());
    let owner = Behaviors::try_receive(move |ctx: Context<'_, Text>, message| unstash(ctx, message, &inner));
    started(&events, owner)
  });
  assert_eq!(running.after_message(Text("boom")), [RESTART_LOGGED, "unstashed got PreRestart"]);
  assert_eq!(running.after_message(Text("ping")), ["caller took ping"]);
}

/// Each unstash on the way out wraps the failure once more, so the outermost one names the behavior.
#[test]
fn a_post_stop_after_two_unstashes_goes_to_the_behavior_of_the_outer_one() {
  let running = running_inside("unstash-stop-two", caller);
  assert_eq!(running.after_message("boom"), ["caller got PostStop"]);
}

/// A supervisor of another type is no end for the failure.
#[test]
fn a_post_stop_past_an_inner_supervisor_goes_to_the_behavior_of_the_outer_unstash() {
  let running = running_inside("unstash-stop-past", |events| caller(events).on_failure::<String>(restart()));
  assert_eq!(running.after_message("boom"), ["caller got PostStop"]);
}

#[test]
fn a_post_stop_after_a_replaced_failure_goes_to_the_behavior_of_the_actor() {
  let returned = Running::start("unstash-replaced-returned", |events| {
    let inner = unstashed(&events);
    let replacing =
      named("caller", &events, move |ctx, message| unstash(ctx, message, &inner).map_err(|_unstashed| failure("own")));
    started(&events, replacing)
  });
  assert_eq!(returned.after_message("boom"), ["caller got PostStop"]);
  let panicked = Running::start("unstash-replaced-panicked", |events| {
    let inner = unstashed(&events);
    let replacing = named("caller", &events, move |ctx, message| match unstash(ctx, message, &inner) {
      | Err(_unstashed) => panic_any(TestError::new("own")),
      | next => next,
    });
    started(&events, replacing)
  });
  assert_eq!(panicked.after_message("boom"), ["caller got PostStop"]);
}

/// The behavior handles the failure of its unstash, and fails at something else in the same turn.
#[test]
fn a_post_stop_after_a_handled_unstash_failure_goes_to_the_behavior_of_the_actor() {
  let running = Running::start("unstash-handled", |events| {
    let inner = unstashed(&events);
    let handling = named("caller", &events, move |ctx, message| {
      assert!(unstash(ctx, message, &inner).is_err());
      Err(failure("own"))
    });
    started(&events, supervised(handling, SupervisorStrategy::stop()))
  });
  assert_eq!(running.after_message("boom"), ["Supervisor StopSupervisor saw failure: own", "caller got PostStop"]);
}

/// The supervisor inside has signalled and forgotten what belongs to its own failure only.
#[test]
fn a_failure_behind_an_inner_restart_belongs_to_the_outer_unstash() {
  let running = running_inside("unstash-fails-behind-restart", |events| {
    let inner = supervised(caller(events), restart());
    named("middle", events, move |ctx, message| {
      drop(unstash(ctx, message, &inner)?);
      Err(failure("own"))
    })
  });
  assert_eq!(running.after_message("boom"), [RESTART_LOGGED, "middle got PostStop", "unstashed got PreRestart"]);
}

/// `BehaviorImpl.failed` carries the `UnstashException` out of the outer unstash, which ends without an
/// exception, and `ActorAdapter.scala:160-162` takes the behavior out of it.
#[test]
fn a_stop_inside_an_outer_unstash_signals_the_behavior_of_the_inner_one() {
  let running = running_inside("unstash-stop-inside", |events| supervised(caller(events), SupervisorStrategy::stop()));
  assert_eq!(running.after_message("boom"), [STOP_LOGGED, "unstashed got PostStop"]);
}

/// `Supervision.scala:177-180` goes on with the behavior of an `UnstashException` only.
#[test]
fn a_resume_goes_on_with_the_behavior_of_the_failure_at_hand() {
  let replaced = Running::start("unstash-resume-replaced", |events| {
    let inner = unstashed(&events);
    let replacing =
      named("caller", &events, move |ctx, message| unstash(ctx, message, &inner).map_err(|_unstashed| failure("boom")));
    started(&events, supervised(replacing, SupervisorStrategy::resume()))
  });
  assert_eq!(replaced.after_message("first"), [RESUME_LOGGED]);
  assert_eq!(replaced.after_message("ping"), ["caller took ping"]);

  let nested =
    running_inside("unstash-resume-inside", |events| supervised(caller(events), SupervisorStrategy::resume()));
  assert_eq!(nested.after_message("boom"), [RESUME_LOGGED]);
  assert_eq!(nested.after_message("ping"), ["unstashed took ping"]);
  assert_eq!(nested.after(Duration::ZERO), NOTHING);
}

/// An unstash that runs does not make its own behavior the one of a failure that it never had.
#[test]
fn a_post_stop_after_a_replaced_failure_inside_an_outer_unstash_goes_to_the_behavior_of_the_outer_one() {
  let running = running_inside("unstash-replaced-inside", |events| {
    let inner = unstashed(events);
    named("middle", events, move |ctx, message| unstash(ctx, message, &inner).map_err(|_unstashed| failure("own")))
  });
  assert_eq!(running.after_message("boom"), ["middle got PostStop"]);
}

/// A behavior named `caller` whose two unstashes fail. It hands on the failure of `first` if `is_first`,
/// and that of `second` otherwise.
fn failing_twice(events: &Events, is_first: bool) -> Behavior<&'static str> {
  let fails = |name| named(name, events, |_ctx, message| Err(failure(message)));
  let (first, second) = (fails("first"), fails("second"));
  named("caller", events, move |ctx, message| {
    let (earlier, later) = (unstash(ctx, message, &first), unstash(ctx, message, &second));
    if is_first {
      earlier
    } else {
      later
    }
  })
}

/// Each `UnstashException` carries its own behavior, whatever else has failed in the turn.
#[test]
fn a_signal_after_two_failed_unstashes_goes_to_the_behavior_of_the_one_handed_on() {
  for (name, is_first) in [("first", true), ("second", false)] {
    let stopped = Running::start(&format!("unstash-twice-stop-{name}"), |events| {
      started(&events, failing_twice(&events, is_first))
    });
    assert_eq!(stopped.after_message("boom"), [format!("{name} got PostStop")]);

    let restarted = Running::start(&format!("unstash-twice-restart-{name}"), |events| {
      started(&events, supervised(failing_twice(&events, is_first), restart()))
    });
    assert_eq!(restarted.after_message("boom"), [RESTART_LOGGED.to_owned(), format!("{name} got PreRestart")]);
    assert_eq!(restarted.after_message("ping"), ["caller took ping"]);

    let resumed = Running::start(&format!("unstash-twice-resume-{name}"), |events| {
      started(&events, supervised(failing_twice(&events, is_first), SupervisorStrategy::resume()))
    });
    assert_eq!(resumed.after_message("boom"), [RESUME_LOGGED]);
    assert_eq!(resumed.after_message("ping"), [format!("{name} took ping")]);
  }
}

/// The restart of a supervisor inside does not touch a failure that the behavior around it still has.
#[test]
fn a_restart_inside_leaves_the_behavior_of_an_earlier_failure_alone() {
  let running = Running::start("unstash-earlier-around-restart", |events| {
    let first = named("first", &events, |_ctx, _message| Err(failure("earlier")));
    let inner = supervised(caller(&events), restart());
    let owner = named("owner", &events, move |ctx, message| {
      let earlier = unstash(ctx, message, &first);
      drop(unstash(ctx, message, &inner)?);
      earlier
    });
    started(&events, owner)
  });
  assert_eq!(running.after_message("boom"), [RESTART_LOGGED, "first got PostStop", "unstashed got PreRestart"]);
}

/// The stubbed context keeps the behaviors apart as well.
#[test]
fn a_behavior_test_kit_resumes_with_the_behavior_of_the_failure_handed_on() {
  for (name, is_first) in [("first", true), ("second", false)] {
    let (sender, events) = mpsc::channel();
    let behavior = supervised(failing_twice(&sender, is_first), SupervisorStrategy::resume());
    let mut kit = BehaviorTestKit::new(behavior);
    for message in ["boom", "ping"] {
      kit.run(message);
    }
    assert_eq!(events.try_iter().collect::<Vec<_>>(), [format!("{name} took ping")]);
  }
}

/// Tells of a value that only the behavior of a failed unstash owns.
type Owned = mpsc::Sender<Weak<()>>;

/// Hands `message` with an unstash to a behavior that fails at it, answers `ping`, and owns a value.
fn unstash_into_owner(ctx: Context<'_, &'static str>, message: &'static str, owned: &Owned) -> Next<&'static str> {
  let value = Arc::new(());
  drop(owned.send(Arc::downgrade(&value)));
  let owner = Behaviors::try_receive(move |_ctx: Context<'_, &'static str>, message| {
    let _owned = &value;
    if message == "ping" {
      Ok(Behaviors::same())
    } else {
      Err(failure(message))
    }
  });
  unstash(ctx, message, &owner)
}

/// Handles the failure of an unstash at each message and each signal. After that it fails at `fail`, and
/// panics at `panic`.
fn handling(owned: &Owned) -> Behavior<&'static str> {
  let (at_message, at_signal) = (owned.clone(), owned.clone());
  Behaviors::try_receive_with_signal(
    move |ctx: Context<'_, &'static str>, message: &'static str| {
      assert!(unstash_into_owner(ctx, message, &at_message).is_err());
      match message {
        | "fail" => Err(failure("own")),
        | "panic" => panic_any(TestError::new("own")),
        | _ => Ok(Behaviors::same()),
      }
    },
    move |ctx, _signal: &Signal| {
      assert!(unstash_into_owner(ctx, "boom", &at_signal).is_err());
      Ok(Behaviors::same())
    },
  )
}

/// Returns for each value since the last call whether a behavior still owns it.
fn still_owned(values: &mpsc::Receiver<Weak<()>>) -> Vec<bool> {
  values.try_iter().map(|value| value.upgrade().is_some()).collect()
}

/// `UnstashException` is garbage once the turn that handled it is over, and its behavior with it. So the
/// stubbed context lets go of the behavior at the end of each turn, as the actor does.
#[test]
fn a_behavior_test_kit_drops_the_behavior_of_a_handled_failure_with_the_turn() {
  let (owned, values) = mpsc::channel();
  let mut kit = BehaviorTestKit::new(Behaviors::setup(move |ctx| {
    assert!(unstash_into_owner(ctx, "boom", &owned).is_err());
    handling(&owned)
  }));
  let mut turns = vec![("start", still_owned(&values))];
  kit.run("boom");
  turns.push(("run", still_owned(&values)));
  kit.self_inbox().actor_ref().tell("boom");
  kit.run_one();
  turns.push(("run_one", still_owned(&values)));
  kit.signal(&Signal::PreRestart);
  turns.push(("signal", still_owned(&values)));
  assert!(kit.try_run("fail").is_err());
  turns.push(("failure", still_owned(&values)));
  assert!(catch_unwind(AssertUnwindSafe(|| kit.run("panic"))).is_err());
  turns.push(("panic", still_owned(&values)));

  // A turn that fails is followed by the one of `PostStop`.
  let (one, two) = (vec![false], vec![false; 2]);
  let released =
    [("start", &one), ("run", &one), ("run_one", &one), ("signal", &one), ("failure", &two), ("panic", &two)];
  assert_eq!(turns, released.map(|(turn, values)| (turn, values.clone())));
}

#[test]
fn the_behavior_test_kit_of_a_child_drops_the_behavior_of_a_handled_failure_with_the_turn() {
  let (owned, values) = mpsc::channel();
  let (children, spawned) = mpsc::channel();
  let mut kit = BehaviorTestKit::<&'static str>::new(Behaviors::setup(move |ctx| {
    let owned = owned.clone();
    let child = Behaviors::setup(move |ctx| {
      assert!(unstash_into_owner(ctx, "boom", &owned).is_err());
      handling(&owned)
    });
    drop(children.send(ctx.spawn(child, "child")));
    Behaviors::empty()
  }));
  let child = spawned.try_recv().expect("the child is spawned");
  assert_eq!(still_owned(&values), [false], "start");
  let child_kit = kit.child_test_kit(&child);
  child_kit.run("boom");
  assert_eq!(still_owned(&values), [false], "run");
  child_kit.signal(&Signal::PreRestart);
  assert_eq!(still_owned(&values), [false], "signal");
}

/// The end of the turn takes the behavior of the failure that was left, and not the one that the
/// supervisor goes on with.
#[test]
fn a_behavior_test_kit_keeps_only_the_behavior_it_resumes_with() {
  for is_first in [true, false] {
    let (owned, values) = mpsc::channel();
    let twice = Behaviors::try_receive(move |ctx: Context<'_, &'static str>, message| {
      let (earlier, later) = (unstash_into_owner(ctx, message, &owned), unstash_into_owner(ctx, message, &owned));
      if is_first {
        earlier
      } else {
        later
      }
    });
    let mut kit = BehaviorTestKit::new(supervised(twice, SupervisorStrategy::resume()));
    kit.run("boom");
    assert_eq!(still_owned(&values), [is_first, !is_first]);
    kit.run("ping");
    assert_eq!(still_owned(&values), NO_VALUES, "`twice` would have made new values");
  }
}

/// A value of the user whose drop panics stays inside, and the next turn runs as ever.
#[test]
fn a_behavior_test_kit_outlives_a_panic_in_the_drop_of_a_handled_failure() {
  struct Frail(Events);

  impl Drop for Frail {
    fn drop(&mut self) {
      tell(&self.0, "dropped");
      panic_any(TestError::new("drop"));
    }
  }

  let (dropped, drops) = mpsc::channel();
  let handling = Behaviors::try_receive(move |ctx: Context<'_, &'static str>, message| {
    for _ in 0..2 {
      let frail = Frail(dropped.clone());
      let owner = Behaviors::try_receive(move |_ctx: Context<'_, &'static str>, message| {
        let _owned = &frail;
        Err(failure(message))
      });
      let stash = StashBuffer::new(1);
      stash.stash(message);
      assert!(stash.try_unstash_all(ctx, owner).is_err());
    }
    Ok(Behaviors::same())
  });
  let mut kit = BehaviorTestKit::new(handling);
  for turn in ["first", "second"] {
    kit.run("boom");
    assert_eq!(drops.try_iter().count(), 2, "{turn} turn");
  }
}
