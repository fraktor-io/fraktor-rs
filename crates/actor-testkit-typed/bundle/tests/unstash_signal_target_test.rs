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

//! After a failed unstash, `PreRestart` and `PostStop` go to the behavior that
//! the unstash ran, past every interceptor and supervisor around it (#3994).
//!
//! The behavior of an `UnstashException` has none of them around it
//! (`StashBufferImpl.scala:204-212`). `RestartSupervisor` signals it
//! (`Supervision.scala:317-334`), and `ActorAdapter` installs it before it sends
//! `PostStop` (`ActorAdapter.scala:156-166, 329-339`). Pekko's
//! `SupervisionSpec` and `StashSpec` have no case for what is around it.

use std::{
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
use fraktor_actor_typed_kernel::{
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal,
    SignalTarget, SupervisorStrategy,
  },
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::TestError;

use crate::unstash_pre_restart_failure_test::{
  backoff, limited, restart, tell, unstashing_into, Events, Running, Text, BACKOFF,
};

const LOGGED: &str = "Supervisor RestartSupervisor saw failure: boom";
const NOTHING: [&str; 0] = [];

/// What a behavior panics with at its last signal. No message fails with it.
#[derive(Debug)]
struct Untidy;

impl fmt::Display for Untidy {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("no cleanup")
  }
}

impl Error for Untidy {}

fn name_of(signal: &Signal) -> Option<&'static str> {
  match signal {
    | Signal::PreRestart => Some("PreRestart"),
    | Signal::PostStop => Some("PostStop"),
    | _ => None,
  }
}

/// Fails at every message with a `TestError`, and tells its last signal.
fn failing(events: Events) -> Behavior<&'static str> {
  Behaviors::try_receive_with_signal(
    |_ctx, message: &'static str| Err(ActorError::from(TestError::new(message))),
    move |_ctx, signal: &Signal| {
      if let Some(name) = name_of(signal) {
        tell(&events, name);
      }
      Ok(Behaviors::same())
    },
  )
}

/// As [`failing`], and panics at its last signal.
fn failing_untidily(events: Events) -> Behavior<&'static str> {
  Behaviors::try_receive_with_signal(
    |_ctx, message: &'static str| Err(ActorError::from(TestError::new(message))),
    move |_ctx, signal: &Signal| {
      if let Some(name) = name_of(signal) {
        tell(&events, name);
        panic_any(Untidy);
      }
      Ok(Behaviors::same())
    },
  )
}

/// Tells each last signal that passes it, and each message `late`.
struct Recorder {
  name: &'static str,
  events: Events,
}

impl<T: Clone + Send + 'static> BehaviorInterceptor<T, T> for Recorder {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    if let Some(signal) = name_of(signal) {
      tell(&self.events, &format!("{} saw {signal}", self.name));
    }
    target.apply(ctx, signal)
  }

  fn is_same(&self, _other: &AnyBehaviorInterceptor<'_>) -> bool {
    false
  }
}

fn recorded<T: Clone + Send + 'static>(name: &'static str, events: &Events, inner: Behavior<T>) -> Behavior<T> {
  let events = events.clone();
  Behaviors::intercept(move || Recorder { name, events: events.clone() }, inner)
}

/// Two interceptors around `inner`, and one between them that changes the message type.
fn recorded_twice(events: &Events, inner: Behavior<&'static str>) -> Behavior<Text> {
  recorded("outer", events, recorded("inner", events, inner).transform_messages(|message: Text| Some(message.0)))
}

/// A behavior without an unstash that fails at `boom`.
fn failing_itself(events: Events) -> Behavior<&'static str> {
  Behaviors::setup(move |_ctx| {
    tell(&events, "started");
    failing(events.clone())
  })
}

fn supervised<T: Clone + Send + 'static>(
  behavior: Behavior<T>,
  strategy: impl Into<SupervisorStrategy>,
) -> Behavior<T> {
  behavior.on_failure::<TestError>(strategy)
}

#[test]
fn a_post_stop_that_panics_after_a_failed_unstash_reaches_no_supervisor() {
  let strategies = [
    ("restart", restart()),
    ("backoff", backoff()),
    ("stop", SupervisorStrategy::stop()),
    ("resume", SupervisorStrategy::resume()),
  ];
  let names = strategies.each_ref().map(|(name, _)| *name);
  let seen = strategies.map(|(name, strategy)| {
    let running = Running::start(&format!("unstash-post-stop-{name}"), |events| {
      unstashing_into(events.clone(), failing_untidily(events)).on_failure::<Untidy>(strategy)
    });
    // The strategy must not start the behavior again, and the actor must have stopped.
    (name, running.after_message("boom"), running.after(BACKOFF), running.after_message("ping"))
  });
  assert_eq!(seen, names.map(|name| (name, vec!["PostStop".to_owned()], vec![], vec![])));
}

#[test]
fn a_post_stop_that_panics_reaches_no_supervisor_across_message_types() {
  let running = Running::start("unstash-post-stop-types", |events| {
    let inner = unstashing_into(events.clone(), failing_untidily(events));
    Behaviors::supervise(inner.transform_messages(|message: Text| Some(message.0))).on_failure::<Untidy>(restart())
  });
  assert_eq!(running.after_message(Text("boom")), ["PostStop"]);
  assert_eq!(running.after_message(Text("ping")), NOTHING);
}

#[test]
fn a_pre_restart_that_panics_with_the_type_of_an_inner_supervisor_is_not_signalled_twice() {
  let running = Running::start("unstash-pre-restart-two", |events| {
    let inner = unstashing_into(events.clone(), failing_untidily(events)).on_failure::<Untidy>(restart());
    supervised(inner, restart())
  });
  assert_eq!(running.after_message("boom"), ["PreRestart", LOGGED, "failure during PreRestart", "started"]);
  assert_eq!(running.after_message("ping"), ["pong"]);
}

#[test]
fn an_interceptor_around_the_unstash_sees_no_pre_restart() {
  let running = Running::start("unstash-intercepted-restart", |events| {
    supervised(recorded("outer", &events, unstashing_into(events.clone(), failing(events.clone()))), restart())
  });
  assert_eq!(running.after_message("boom"), ["PreRestart", LOGGED, "started"]);
  assert_eq!(running.after_message("ping"), ["pong"]);
}

#[test]
fn interceptors_of_other_message_types_see_no_pre_restart() {
  let running = Running::start("unstash-intercepted-restart-types", |events| {
    supervised(recorded_twice(&events, unstashing_into(events.clone(), failing(events.clone()))), restart())
  });
  assert_eq!(running.after_message(Text("boom")), ["PreRestart", LOGGED, "started"]);
  assert_eq!(running.after_message(Text("ping")), ["pong"]);
}

#[test]
fn interceptors_around_the_unstash_see_no_post_stop() {
  let same_type = Running::start("unstash-intercepted-stop", |events| {
    recorded("outer", &events, unstashing_into(events.clone(), failing(events.clone())))
  });
  assert_eq!(same_type.after_message("boom"), ["PostStop"]);
  let other_types = Running::start("unstash-intercepted-stop-types", |events| {
    recorded_twice(&events, unstashing_into(events.clone(), failing(events.clone())))
  });
  assert_eq!(other_types.after_message(Text("boom")), ["PostStop"]);
}

/// `target.signalRestart` and `ActorAdapter.postStop` signal the whole behavior.
#[test]
fn interceptors_see_both_signals_without_an_unstash() {
  let restarting = Running::start("no-unstash-restart", |events| {
    supervised(recorded_twice(&events, failing_itself(events.clone())), restart())
  });
  assert_eq!(
    restarting.after_message(Text("boom")),
    ["PreRestart", LOGGED, "inner saw PreRestart", "outer saw PreRestart", "started"]
  );
  let stopping = Running::start("no-unstash-stop", |events| recorded_twice(&events, failing_itself(events.clone())));
  assert_eq!(stopping.after_message(Text("boom")), ["PostStop", "inner saw PostStop", "outer saw PostStop"]);
}

/// The behavior of the `UnstashException` is the whole one that the unstash got.
#[test]
fn an_interceptor_of_the_unstashed_behavior_sees_both_signals() {
  let unstashing = |events: Events| {
    let inner = recorded("inner", &events, failing(events.clone()));
    recorded("outer", &events, unstashing_into(events.clone(), inner))
  };
  let restarting = Running::start("unstash-into-restart", |events| supervised(unstashing(events), restart()));
  assert_eq!(restarting.after_message("boom"), ["PreRestart", LOGGED, "inner saw PreRestart", "started"]);
  let stopping = Running::start("unstash-into-stop", unstashing);
  assert_eq!(stopping.after_message("boom"), ["PostStop", "inner saw PostStop"]);
}

/// The hand-out of a restart runs the whole behavior that has started again
/// (`Supervision.scala:407-411`), so its interceptors see the signal.
#[test]
fn an_interceptor_sees_the_pre_restart_of_a_message_that_a_restart_hands_out() {
  let running = Running::start("unstash-handed-out", |events| {
    supervised(recorded("outer", &events, failing_itself(events.clone())), backoff())
  });
  let failure = |count| format!("Supervisor RestartSupervisor saw failure [{count}]: boom");
  let signalled = ["PreRestart".to_owned(), failure(1), "outer saw PreRestart".to_owned()];
  assert_eq!(running.after_message("boom"), signalled);
  assert_eq!(running.after_message("boom"), NOTHING, "the message waits");
  let signalled = ["PreRestart".to_owned(), failure(2), "outer saw PreRestart".to_owned(), "started".to_owned()];
  assert_eq!(running.after(BACKOFF), signalled);
}

/// A behavior whose start `number` is `starts(number)`, counted from 1.
fn starting(
  events: Events,
  starts: impl Fn(usize, &mut dyn ActorContext<&'static str>) -> Result<Behavior<&'static str>, ActorError>
    + Send
    + Sync
    + 'static,
) -> Behavior<&'static str> {
  let count = Arc::new(AtomicUsize::new(0));
  Behaviors::try_setup(move |ctx: &mut dyn ActorContext<&'static str>| {
    tell(&events, "started");
    starts(count.fetch_add(1, Ordering::Relaxed) + 1, ctx)
  })
}

/// Hands `message` with an unstash to `inner`.
fn unstash(
  ctx: &mut dyn ActorContext<&'static str>,
  message: &'static str,
  inner: Behavior<&'static str>,
) -> Result<Behavior<&'static str>, ActorError> {
  let stash = StashBuffer::new(1);
  stash.stash(message);
  stash.try_unstash_all(ctx, inner)
}

/// A failure in the start of a restart signals the behavior of an unstash in it
/// (`Supervision.scala:417-422`).
#[test]
fn an_interceptor_sees_no_pre_restart_of_an_unstash_in_the_start_of_a_restart() {
  let running = Running::start("unstash-in-start", |events| {
    let inner = starting(events.clone(), {
      let events = events.clone();
      move |number, ctx| {
        if number == 2 {
          unstash(ctx, "boom", failing(events.clone()))
        } else {
          Ok(failing(events.clone()))
        }
      }
    });
    supervised(recorded("outer", &events, inner), limited(3))
  });
  assert_eq!(
    running.after_message("boom"),
    ["PreRestart", "PreRestart", LOGGED, LOGGED, "outer saw PreRestart", "started", "started"]
  );
}

/// Nothing installs the behavior of an unstash in the first start
/// (`ActorAdapter.scala:303-311`), and the actor cell drops the actor before it
/// could send `PostStop` (`ActorCell.scala:661-702`).
#[test]
fn a_failed_unstash_in_the_first_start_signals_nobody() {
  let start = |events: &Events| {
    let signals = events.clone();
    starting(events.clone(), move |_number, ctx| unstash(ctx, "boom", failing(signals.clone())))
  };
  let plain = Running::start("unstash-first-start", |events| start(&events));
  assert_eq!(plain.after_message("ping"), NOTHING);
  let intercepted =
    Running::start("unstash-first-start-intercepted", |events| recorded("outer", &events, start(&events)));
  assert_eq!(intercepted.after_message("ping"), NOTHING);
}

/// A failure that is no `UnstashException` signals the behavior that it left
/// (`Supervision.scala:330-332`), also when an unstash has failed before it.
#[test]
fn a_failure_in_place_of_the_one_of_an_unstash_signals_the_behavior_that_it_left() {
  let running = Running::start("unstash-replaced", |events| {
    let inner = starting(events.clone(), move |_number, _ctx| {
      let (unstashed, signals) = (events.clone(), events.clone());
      Ok(Behaviors::try_receive_with_signal(
        move |ctx: &mut dyn ActorContext<&'static str>, message: &'static str| {
          let result = unstash(ctx, message, failing(unstashed.clone()));
          result.map_err(|_| ActorError::from(TestError::new("boom")))
        },
        move |_ctx, signal: &Signal| {
          if let Some(signal) = name_of(signal) {
            tell(&signals, &format!("the one that replaced it got {signal}"));
          }
          Ok(Behaviors::same())
        },
      ))
    });
    supervised(inner, restart())
  });
  assert_eq!(running.after_message("first"), [LOGGED, "started", "the one that replaced it got PreRestart"]);
}

/// A behavior that hands a message to another one at `PreRestart`, which fails.
/// That failure is only logged, so the next failure has its own behavior.
#[test]
fn a_failed_unstash_at_pre_restart_leaves_no_behavior_for_the_next_failure() {
  let running = Running::start("unstash-at-pre-restart", |events| {
    let named = |name: &'static str, events: Events| {
      Behaviors::try_receive_with_signal(
        |_ctx, message: &'static str| Err(ActorError::from(TestError::new(message))),
        move |_ctx, signal: &Signal| {
          if let Some(signal) = name_of(signal) {
            tell(&events, &format!("{name} got {signal}"));
          }
          Ok(Behaviors::same())
        },
      )
    };
    let inner = starting(events.clone(), move |number, ctx| {
      if number == 2 {
        return unstash(ctx, "boom", named("new", events.clone()));
      }
      let events = events.clone();
      Ok(Behaviors::try_receive_with_signal(
        |_ctx, message: &'static str| Err(ActorError::from(TestError::new(message))),
        move |ctx, signal: &Signal| {
          if *signal == Signal::PreRestart {
            return unstash(ctx, "late", named("old", events.clone()));
          }
          Ok(Behaviors::same())
        },
      ))
    });
    supervised(inner, limited(3))
  });
  assert_eq!(
    running.after_message("boom"),
    [LOGGED, LOGGED, "failure during PreRestart", "new got PreRestart", "started", "started"]
  );
}

/// At `PostStop` the behavior of the `UnstashException` is the current one
/// (`ActorAdapter.scala:156-166`), which `same` stands for in an unstash
/// (`StashBufferImpl.scala:234-240`).
#[test]
fn a_post_stop_after_a_failed_unstash_runs_in_the_unstashed_behavior() {
  let running = Running::start("unstash-current", |events| {
    let owner = Behaviors::with_stash(2, {
      let events = events.clone();
      move |stash| {
        tell(&events, "started");
        let events = events.clone();
        Behaviors::try_receive(move |ctx: &mut dyn ActorContext<&'static str>, message| {
          if message == "late" {
            tell(&events, "the owner took late");
            return Ok(Behaviors::same());
          }
          stash.stash(message);
          stash.stash("late");
          let (taken, rest) = (events.clone(), stash.clone());
          let inner = Behaviors::try_receive_with_signal(
            move |_ctx, message: &'static str| {
              if message == "late" {
                tell(&taken, "the unstashed one took late");
                return Ok(Behaviors::same());
              }
              Err(ActorError::from(TestError::new(message)))
            },
            move |ctx, signal: &Signal| {
              if *signal == Signal::PostStop {
                return rest.try_unstash_all(ctx, Behaviors::same());
              }
              Ok(Behaviors::same())
            },
          );
          stash.try_unstash_all(ctx, inner)
        })
      }
    });
    recorded("outer", &events, owner)
  });
  assert_eq!(running.after_message("boom"), ["the unstashed one took late"]);
  assert_eq!(running.after(Duration::ZERO), NOTHING);
}
