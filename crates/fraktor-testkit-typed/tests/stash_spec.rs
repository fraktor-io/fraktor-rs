// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `StashSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala`).
//!
//! Every case spawns its actor in the system of an `ActorTestKit` and checks
//! it with `TestProbe`s, as the original's `ScalaTestWithActorTestKit` does.
//! The two cases of `AbstractStashSpec` run once for each of its subclasses:
//! `ImmutableStashSpec` builds the behavior from functions, and
//! `MutableStashSpec` from an `AbstractBehavior`, which fraktor writes as an
//! `ExtensibleBehavior` that returns `same` where the original returns
//! `this`.
//!
//! fraktor's `unstash` and `unstash_all` take the context, and the factory of
//! `Behaviors::with_stash` does not. Where the original unstashes inside the
//! factory of `withStash`, the port nests a `Behaviors::setup` to get the
//! context; where it unstashes inside `receiveMessage`, the port uses
//! `receive`, which also hands the handler the context. The original's
//! `context.log.debug` lines only log, and are left out until the typed
//! context has a log (#1336).
//!
//! The failure cases expect the failure's error through `LoggingTestKit`
//! (#1395); the `ActorTestKit`'s system gives the error of a `TestException`
//! panic its text (#1796), and a supervisor names itself and that text, as
//! Pekko's `AbstractSupervisor.log` does.

use std::{
  panic::panic_any,
  sync::{Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, PartialReceive, Signal, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestException, TestKitSettings,
};

#[derive(Clone, Debug)]
enum Command {
  Msg(String),
  Unstashed(Box<Command>),
  Stash,
  UnstashAll,
  Unstash,
  GetProcessed(ActorRef<Vec<String>>),
  GetStashSize(ActorRef<usize>),
}

fn msg(text: &str) -> Command {
  Command::Msg(text.to_owned())
}

fn unstashed(command: Command) -> Command {
  Command::Unstashed(Box::new(command))
}

fn processed(texts: &[&str]) -> Vec<String> {
  texts.iter().map(|text| (*text).to_owned()).collect()
}

/// `AbstractStashSpec.immutableStash`.
fn immutable_stash() -> Behavior<Command> {
  Behaviors::setup(|_: &mut dyn ActorContext<Command>| Behaviors::with_stash(10, |buffer| active(buffer, Vec::new())))
}

fn active(buffer: StashBuffer<Command>, processed: Vec<String>) -> Behavior<Command> {
  Behaviors::receive(move |_, command| match command {
    | Command::Msg(text) => {
      let mut next = processed.clone();
      next.push(text);
      active(buffer.clone(), next)
    },
    | Command::GetProcessed(reply_to) => {
      reply_to.tell(processed.clone());
      Behaviors::same()
    },
    | Command::Stash => stashing(buffer.clone(), processed.clone()),
    | Command::GetStashSize(reply_to) => {
      reply_to.tell(0);
      Behaviors::same()
    },
    | Command::UnstashAll | Command::Unstash => Behaviors::unhandled(),
    | Command::Unstashed(command) => panic!("Unexpected Unstashed({command:?}) in active"),
  })
}

fn stashing(buffer: StashBuffer<Command>, processed: Vec<String>) -> Behavior<Command> {
  Behaviors::receive(move |context, command| match command {
    | command @ (Command::Msg(_) | Command::GetProcessed(_)) => {
      buffer.stash(command);
      Behaviors::same()
    },
    | Command::GetStashSize(reply_to) => {
      reply_to.tell(buffer.size());
      Behaviors::same()
    },
    | Command::UnstashAll => buffer.unstash_all(context, active(buffer.clone(), processed.clone())),
    | Command::Unstash => unstash_two(
      context,
      &buffer,
      unstashing(buffer.clone(), processed.clone()),
      active(buffer.clone(), processed.clone()),
    ),
    | Command::Stash => Behaviors::unhandled(),
    | Command::Unstashed(command) => panic!("Unexpected Unstashed({command:?}) in stashing"),
  })
}

fn unstashing(buffer: StashBuffer<Command>, processed: Vec<String>) -> Behavior<Command> {
  Behaviors::receive(move |context, command| match command {
    | Command::Unstashed(command) => match *command {
      | Command::Msg(text) => {
        let mut next = processed.clone();
        next.push(text);
        unstashing(buffer.clone(), next)
      },
      | Command::GetProcessed(reply_to) => {
        reply_to.tell(processed.clone());
        Behaviors::same()
      },
      | command => panic!("Unexpected Unstashed({command:?}) in unstashing"),
    },
    | command @ (Command::Msg(_) | Command::GetProcessed(_)) => {
      buffer.stash(command);
      Behaviors::same()
    },
    | Command::Stash => stashing(buffer.clone(), processed.clone()),
    | Command::Unstash => unstash_two(
      context,
      &buffer,
      unstashing(buffer.clone(), processed.clone()),
      active(buffer.clone(), processed.clone()),
    ),
    | Command::GetStashSize(reply_to) => {
      reply_to.tell(buffer.size());
      Behaviors::same()
    },
    | Command::UnstashAll => Behaviors::unhandled(),
  })
}

/// The `Unstash` branch the original repeats in `stashing` and
/// `unstashing`: once the buffer is empty, become `done`; otherwise ask for
/// the next `Unstash` and unstash two messages into `unstashing`.
fn unstash_two(
  context: &mut dyn ActorContext<Command>,
  buffer: &StashBuffer<Command>,
  unstashing: Behavior<Command>,
  done: Behavior<Command>,
) -> Behavior<Command> {
  if buffer.is_empty() {
    return done;
  }
  context.self_ref().tell(Command::Unstash);
  buffer.unstash(context, unstashing, 2, unstashed)
}

/// `AbstractStashSpec.MutableStash`.
struct MutableStash {
  buffer: StashBuffer<Command>,
  state: Mutex<MutableState>,
}

#[derive(Default)]
struct MutableState {
  stashing: bool,
  processed: Vec<String>,
}

impl ExtensibleBehavior<Command> for MutableStash {
  fn receive(
    &self,
    context: &mut dyn ActorContext<Command>,
    command: Command,
  ) -> Result<Behavior<Command>, ActorError> {
    let mut state = self.state.lock().unwrap();
    match command {
      | Command::Msg(text) => {
        if state.stashing {
          self.buffer.stash(Command::Msg(text));
        } else {
          state.processed.push(text);
        }
        Ok(Behaviors::same())
      },
      | Command::GetProcessed(reply_to) => {
        if state.stashing {
          self.buffer.stash(Command::GetProcessed(reply_to));
        } else {
          reply_to.tell(state.processed.clone());
        }
        Ok(Behaviors::same())
      },
      | Command::GetStashSize(reply_to) => {
        reply_to.tell(self.buffer.size());
        Ok(Behaviors::same())
      },
      | Command::Stash => {
        state.stashing = true;
        Ok(Behaviors::same())
      },
      | Command::UnstashAll => {
        state.stashing = false;
        drop(state);
        self.buffer.try_unstash_all(context, Behaviors::same())
      },
      | Command::Unstash => {
        if self.buffer.is_empty() {
          state.stashing = false;
          Ok(Behaviors::same())
        } else {
          drop(state);
          context.self_ref().tell(Command::Unstash);
          self.buffer.try_unstash(context, Behaviors::same(), 2, unstashed)
        }
      },
      | Command::Unstashed(command) => match *command {
        | Command::Msg(text) => {
          state.processed.push(text);
          Ok(Behaviors::same())
        },
        | Command::GetProcessed(reply_to) => {
          reply_to.tell(state.processed.clone());
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    }
  }

  fn receive_signal(&self, _: &mut dyn ActorContext<Command>, _: &Signal) -> Result<Behavior<Command>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

/// `MutableStashSpec.behaviorUnderTest`.
fn mutable_stash() -> Behavior<Command> {
  Behaviors::with_stash(10, |buffer| {
    Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
      Behavior::from_extensible(Arc::new(MutableStash {
        buffer: buffer.clone(),
        state: Mutex::new(MutableState::default()),
      }))
    })
  })
}

/// Runs `case` once for each subclass of `AbstractStashSpec`, in a test kit
/// whose system is named after the subclass, as the original's is, with the
/// subclass's `behaviorUnderTest`.
fn for_each_stash_spec(case: impl Fn(&ActorTestKit, Behavior<Command>)) {
  for (spec, behavior_under_test) in [("ImmutableStashSpec", immutable_stash()), ("MutableStashSpec", mutable_stash())]
  {
    case(&ActorTestKit::new(spec), behavior_under_test);
  }
}

#[test]
fn stashing_must_support_unstash_all() {
  for_each_stash_spec(|kit, behavior_under_test| {
    let actor = kit.spawn(behavior_under_test);
    let probe = kit.create_test_probe_named::<Vec<String>>("probe");
    let size_probe = kit.create_test_probe_named::<usize>("sizeProbe");

    actor.tell(msg("a"));
    actor.tell(msg("b"));
    actor.tell(msg("c"));

    actor.tell(Command::Stash);
    actor.tell(msg("d"));
    actor.tell(msg("e"));
    actor.tell(msg("f"));
    actor.tell(Command::GetStashSize(size_probe.actor_ref().clone()));
    size_probe.expect_message(3);

    actor.tell(Command::UnstashAll);
    actor.tell(Command::GetProcessed(probe.actor_ref().clone()));
    probe.expect_message(processed(&["a", "b", "c", "d", "e", "f"]));
  });
}

#[test]
fn stashing_must_support_unstash_a_few_at_a_time() {
  for_each_stash_spec(|kit, behavior_under_test| {
    let actor = kit.spawn(behavior_under_test);
    let probe = kit.create_test_probe_named::<Vec<String>>("probe");
    let size_probe = kit.create_test_probe_named::<usize>("sizeProbe");

    actor.tell(msg("a"));
    actor.tell(msg("b"));
    actor.tell(msg("c"));

    actor.tell(Command::Stash);
    actor.tell(msg("d"));
    actor.tell(msg("e"));
    actor.tell(msg("f"));
    actor.tell(Command::GetStashSize(size_probe.actor_ref().clone()));
    size_probe.expect_message(3);

    actor.tell(Command::Unstash);
    // The original notes that `g` might arrive in the middle of the
    // unstashing, and that `GetProcessed` is stashed until all is unstashed.
    actor.tell(msg("g"));
    actor.tell(Command::GetProcessed(probe.actor_ref().clone()));
    probe.expect_message(processed(&["a", "b", "c", "d", "e", "f", "g"]));
  });
}

#[test]
fn unstashing_must_work_with_initial_behaviors_same() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  // Unstashing is inside setup.
  let actor = kit.spawn(Behaviors::receive_message(move |message: String| {
    if message == "unstash" {
      Behaviors::with_stash(10, |stash| {
        Behaviors::setup(move |context| {
          stash.stash(String::from("one"));
          stash.unstash_all(context, Behaviors::same())
        })
      })
    } else {
      reply.tell(message);
      Behaviors::same()
    }
  }));

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
}

#[test]
fn unstashing_must_work_with_intermediate_behaviors_same() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  // Unstashing is inside setup.
  let actor = kit.spawn(Behaviors::receive_message_partial(move |message: String| {
    let reply = reply.clone();
    if message != "unstash" {
      return PartialReceive::Unhandled(message);
    }
    PartialReceive::Handled({
      Behaviors::with_stash(10, move |stash| {
        let reply = reply.clone();
        Behaviors::setup(move |context| {
          stash.stash(String::from("one"));
          stash.stash(String::from("two"));
          let reply = reply.clone();
          stash.unstash_all(
            context,
            Behaviors::receive_message(move |message| {
              reply.tell(message);
              Behaviors::same()
            }),
          )
        })
      })
    })
  }));

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
  probe.expect_message(String::from("two"));
  actor.tell(String::from("three"));
  probe.expect_message(String::from("three"));
}

#[test]
fn unstashing_must_work_with_supervised_initial_behaviors_same() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  // Unstashing is inside setup.
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::receive_message_partial(move |message: String| {
      if message == "unstash" {
        PartialReceive::Handled(Behaviors::with_stash(10, |stash| {
          Behaviors::setup(move |context| {
            stash.stash(String::from("one"));
            stash.unstash_all(context, Behaviors::same())
          })
        }))
      } else {
        reply.tell(message);
        PartialReceive::Handled(Behaviors::same())
      }
    }))
    .on_failure::<TestException>(SupervisorStrategy::stop()),
  );

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
  actor.tell(String::from("two"));
  probe.expect_message(String::from("two"));
}

#[test]
fn unstashing_must_work_with_supervised_intermediate_behaviors_same() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  // Unstashing is inside setup.
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::receive_message_partial(move |message: String| {
      let reply = reply.clone();
      if message != "unstash" {
        return PartialReceive::Unhandled(message);
      }
      PartialReceive::Handled({
        Behaviors::with_stash(10, move |stash| {
          let reply = reply.clone();
          Behaviors::setup(move |context| {
            stash.stash(String::from("one"));
            stash.stash(String::from("two"));
            let reply = reply.clone();
            stash.unstash_all(
              context,
              Behaviors::receive_message(move |message| {
                reply.tell(message);
                Behaviors::same()
              }),
            )
          })
        })
      })
    }))
    .on_failure::<TestException>(SupervisorStrategy::stop()),
  );

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
  probe.expect_message(String::from("two"));
  actor.tell(String::from("three"));
  probe.expect_message(String::from("three"));
}

#[test]
fn unstashing_must_work_with_behaviors_same_when_switching_behavior_while_unstashing_one() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::receive_message(move |message: String| {
    if message != "unstash" {
      reply.tell(format!("unexpected [{message}] in first Behavior"));
      return Behaviors::stopped();
    }
    let reply = reply.clone();
    Behaviors::with_stash(10, move |stash| {
      let reply = reply.clone();
      Behaviors::setup(move |context| {
        stash.stash(String::from("a"));
        stash.stash(String::from("b1"));
        stash.stash(String::from("b2"));
        stash.unstash(context, expecting_a(stash.clone(), reply.clone()), 1, |message| message)
      })
    })
  }));

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("a"));
  probe.expect_message(String::from("b1"));
  probe.expect_message(String::from("b2"));
}

fn expecting_a(stash: StashBuffer<String>, probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::receive(move |context, message| {
    if message == "a" {
      probe.tell(String::from("a"));
      stash.unstash(context, expecting_b(stash.clone(), probe.clone()), 1, |message| message)
    } else {
      probe.tell(format!("unexpected [{message}] when expecting [a]"));
      Behaviors::stopped()
    }
  })
}

fn expecting_b(stash: StashBuffer<String>, probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::receive(move |context, message| {
    if message == "b1" || message == "b2" {
      probe.tell(message);
      stash.unstash(context, Behaviors::same(), 1, |message| message)
    } else {
      probe.tell(format!("unexpected [{message}] when expecting [b]"));
      Behaviors::stopped()
    }
  })
}

#[test]
fn unstashing_must_be_possible_in_combination_with_setup() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
    let reply = reply.clone();
    Behaviors::with_stash(10, move |stash| {
      stash.stash(String::from("one"));

      // Unstashing is inside setup.
      let reply = reply.clone();
      Behaviors::receive_message(move |message: String| {
        if message == "unstash" {
          let stash = stash.clone();
          Behaviors::setup(move |context| stash.unstash_all(context, Behaviors::same()))
        } else {
          reply.tell(message);
          Behaviors::same()
        }
      })
    })
  }));

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
}

#[test]
fn unstashing_must_deal_with_initial_stop() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(Behaviors::with_stash(10, |stash| {
    stash.stash(String::from("one"));

    Behaviors::receive(move |context, message: String| {
      if message == "unstash" {
        stash.unstash_all(context, Behaviors::stopped())
      } else {
        Behaviors::unhandled()
      }
    })
  }));

  actor.tell(String::from("unstash"));
  probe.expect_terminated(&actor);
}

#[test]
fn unstashing_must_work_with_initial_same() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_stash(10, move |stash| {
    stash.stash(String::from("one"));
    stash.stash(String::from("two"));

    let reply = reply.clone();
    Behaviors::receive(move |context, message: String| {
      if message == "unstash" {
        stash.unstash_all(context, Behaviors::same())
      } else {
        reply.tell(message);
        Behaviors::same()
      }
    })
  }));
  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
  probe.expect_message(String::from("two"));
}

/// The `unstashing(n)` of `UnstashingSpec.stashingBehavior`.
fn unstashing_counted(stash: StashBuffer<String>, probe: ActorRef<String>, n: usize) -> Behavior<String> {
  let on_signal_probe = probe.clone();
  Behaviors::receive_with_signal(
    move |context, message: String| match message.as_str() {
      | "stash" => {
        probe.tell(format!("unstashing-{n}"));
        unstashing_counted(stash.clone(), probe.clone(), n + 1)
      },
      | "stash-fail" => {
        probe.tell(format!("stash-fail-{n}"));
        panic_any(TestException::new("unstash-fail"))
      },
      | "get-current" => {
        probe.tell(format!("current-{n}"));
        Behaviors::same()
      },
      | "get-stash-size" => {
        probe.tell(format!("stash-size-{}", stash.size()));
        Behaviors::same()
      },
      | "unstash" => stash.unstash_all(context, unstashing_counted(stash.clone(), probe.clone(), n)),
      | _ => Behaviors::unhandled(),
    },
    move |_, signal| {
      match signal {
        | Signal::PreRestart => on_signal_probe.tell(format!("pre-restart-{n}")),
        | Signal::PostStop => on_signal_probe.tell(format!("post-stop-{n}")),
        | _ => {},
      }
      Behaviors::same()
    },
  )
}

/// How long the slow stopping child takes over its `PostStop`, before the
/// test kit's time factor dilates it.
const SLOW_STOP: Duration = Duration::from_millis(200);

/// `UnstashingSpec.slowStoppingChild`. Pekko holds the child on a latch the
/// test releases; the test kit runs the system on the test's thread, so the
/// child is slow for a fixed time instead, as in `timer_spec.rs`.
fn slow_stopping_child() -> Behavior<String> {
  Behaviors::receive_signal(|_, signal| {
    if matches!(signal, Signal::PostStop) {
      thread::sleep(TestKitSettings::new().dilated(SLOW_STOP));
    }
    Behaviors::same()
  })
}

/// `UnstashingSpec.stashingBehavior`.
fn stashing_behavior(probe: ActorRef<String>, with_slow_stopping_child: bool) -> Behavior<String> {
  Behaviors::setup(move |context| {
    if with_slow_stopping_child {
      context.spawn_anonymous(slow_stopping_child());
    }
    let probe = probe.clone();
    Behaviors::with_stash(10, move |stash| {
      let probe = probe.clone();
      Behaviors::receive(move |context, message: String| {
        if message.starts_with("stash") {
          stash.stash(message);
          return Behaviors::same();
        }
        match message.as_str() {
          | "unstash" => stash.unstash_all(context, unstashing_counted(stash.clone(), probe.clone(), 0)),
          | "get-current" => {
            probe.tell(String::from("current-00"));
            Behaviors::same()
          },
          | "get-stash-size" => {
            probe.tell(format!("stash-size-{}", stash.size()));
            Behaviors::same()
          },
          | _ => Behaviors::unhandled(),
        }
      })
    })
  })
}

/// `UnstashingSpec.testPostStop`.
fn test_post_stop(kit: &ActorTestKit, probe: &TestProbe<String>, actor: &ActorRef<String>) {
  actor.tell(String::from("stash"));
  actor.tell(String::from("stash"));
  actor.tell(String::from("stash-fail"));
  actor.tell(String::from("stash"));
  LoggingTestKit::error_cause::<TestException>().with_message_contains("unstash-fail").expect(kit.system(), || {
    actor.tell(String::from("unstash"));
    probe.expect_message(String::from("unstashing-0"));
    probe.expect_message(String::from("unstashing-1"));
    probe.expect_message(String::from("stash-fail-2"));
    probe.expect_message(String::from("post-stop-2"));
  });
}

#[test]
fn unstashing_must_signal_post_stop_to_the_latest_unstashed_behavior_on_failure() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(stashing_behavior(probe.actor_ref().clone(), false));
  test_post_stop(&kit, &probe, &actor);
}

#[test]
fn unstashing_must_signal_post_stop_to_the_latest_unstashed_behavior_on_failure_with_stop_supervision() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(
    Behaviors::supervise(stashing_behavior(probe.actor_ref().clone(), false))
      .on_failure::<TestException>(SupervisorStrategy::stop()),
  );
  test_post_stop(&kit, &probe, &actor);
}

/// `UnstashingSpec.testPreRestart`.
fn test_pre_restart(kit: &ActorTestKit, probe: &TestProbe<String>, actor: &ActorRef<String>) {
  actor.tell(String::from("stash"));
  actor.tell(String::from("stash"));
  actor.tell(String::from("stash-fail"));
  actor.tell(String::from("stash"));
  LoggingTestKit::error_cause::<TestException>()
    .with_message_regex("Supervisor RestartSupervisor saw failure.*: unstash-fail")
    .expect(kit.system(), || {
      actor.tell(String::from("unstash"));
      // Pekko stashes this in the restart supervisor's own stash while the
      // slow stopping child stops; either way the restarted behavior answers.
      actor.tell(String::from("get-current"));

      probe.expect_message(String::from("unstashing-0"));
      probe.expect_message(String::from("unstashing-1"));
      probe.expect_message(String::from("stash-fail-2"));
      probe.expect_message(String::from("pre-restart-2"));

      probe.expect_message(String::from("current-00"));

      actor.tell(String::from("get-stash-size"));
      probe.expect_message(String::from("stash-size-0"));
    });
}

#[test]
fn unstashing_must_signal_pre_restart_to_the_latest_unstashed_behavior_on_failure_with_restart_supervision() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(
    Behaviors::supervise(stashing_behavior(probe.actor_ref().clone(), false))
      .on_failure::<TestException>(SupervisorStrategy::restart()),
  );

  test_pre_restart(&kit, &probe, &actor);
  // One more time to ensure that the restart strategy is kept.
  test_pre_restart(&kit, &probe, &actor);
}

#[test]
fn unstashing_must_signal_pre_restart_to_the_latest_unstashed_behavior_on_failure_with_restart_supervision_and_slow_stopping_child(
) {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(
    Behaviors::supervise(stashing_behavior(probe.actor_ref().clone(), true))
      .on_failure::<TestException>(SupervisorStrategy::restart()),
  );

  test_pre_restart(&kit, &probe, &actor);
}

fn backoff() -> SupervisorStrategy {
  let delay = TestKitSettings::new().dilated(Duration::from_millis(100));
  SupervisorStrategy::restart_with_backoff(delay, delay, 0.0).into()
}

#[test]
fn unstashing_must_signal_pre_restart_to_the_latest_unstashed_behavior_on_failure_with_backoff_supervision() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(
    Behaviors::supervise(stashing_behavior(probe.actor_ref().clone(), false)).on_failure::<TestException>(backoff()),
  );

  test_pre_restart(&kit, &probe, &actor);
  // One more time to ensure that the backoff strategy is kept.
  test_pre_restart(&kit, &probe, &actor);
}

#[test]
fn unstashing_must_signal_pre_restart_to_the_latest_unstashed_behavior_on_failure_with_backoff_supervision_and_slow_stopping_child(
) {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(
    Behaviors::supervise(stashing_behavior(probe.actor_ref().clone(), true)).on_failure::<TestException>(backoff()),
  );

  test_pre_restart(&kit, &probe, &actor);
}

#[test]
fn unstashing_must_handle_resume_correctly_on_failure_unstashing() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(
    Behaviors::supervise(stashing_behavior(probe.actor_ref().clone(), false))
      .on_failure::<TestException>(SupervisorStrategy::resume()),
  );

  for message in ["stash", "stash", "stash-fail", "stash", "stash", "stash", "stash-fail", "stash"] {
    actor.tell(String::from(message));
  }
  LoggingTestKit::error_cause::<TestException>()
    .with_message_contains("Supervisor ResumeSupervisor saw failure: unstash-fail")
    .expect(kit.system(), || {
      actor.tell(String::from("unstash"));
      actor.tell(String::from("get-current"));

      probe.expect_message(String::from("unstashing-0"));
      probe.expect_message(String::from("unstashing-1"));
      probe.expect_message(String::from("stash-fail-2"));
      probe.expect_message(String::from("current-2"));
      actor.tell(String::from("get-stash-size"));
      probe.expect_message(String::from("stash-size-5"));
    });

  actor.tell(String::from("unstash"));
  actor.tell(String::from("get-current"));
  probe.expect_message(String::from("unstashing-2"));
  probe.expect_message(String::from("unstashing-3"));
  probe.expect_message(String::from("unstashing-4"));
  probe.expect_message(String::from("stash-fail-5"));
  probe.expect_message(String::from("current-5"));
  actor.tell(String::from("get-stash-size"));
  probe.expect_message(String::from("stash-size-1"));

  actor.tell(String::from("unstash"));
  actor.tell(String::from("get-current"));
  probe.expect_message(String::from("unstashing-5"));
  probe.expect_message(String::from("current-6"));

  actor.tell(String::from("get-stash-size"));
  probe.expect_message(String::from("stash-size-0"));
}

#[test]
fn unstashing_must_deal_with_unhandled_the_same_way_as_normal_unhandled() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let unhandled_probe = kit.create_unhandled_message_probe();
  let reply = probe.actor_ref().clone();

  fn unstashing(reply: ActorRef<String>, n: usize) -> Behavior<String> {
    Behaviors::receive_message_partial(move |message: String| match message.as_str() {
      | "unhandled" => PartialReceive::Handled(Behaviors::unhandled()),
      | "handled" => {
        reply.tell(format!("handled {n}"));
        PartialReceive::Handled(unstashing(reply.clone(), n + 1))
      },
      | _ => PartialReceive::Unhandled(message),
    })
  }

  let actor = kit.spawn(Behaviors::with_stash(10, move |stash| {
    stash.stash(String::from("unhandled"));
    stash.stash(String::from("handled"));
    stash.stash(String::from("handled"));
    stash.stash(String::from("unhandled"));
    stash.stash(String::from("handled"));

    let reply = reply.clone();
    let stash = stash.clone();
    Behaviors::receive_partial(move |context, message: String| {
      if message == "unstash" {
        PartialReceive::Handled(stash.unstash_all(context, unstashing(reply.clone(), 1)))
      } else {
        PartialReceive::Unhandled(message)
      }
    })
  }));

  actor.tell(String::from("unstash"));

  let first_unhandled = unhandled_probe.receive_message();
  assert_eq!(first_unhandled.with_message::<String, _>(|message| message == "unhandled"), Some(true));
  probe.expect_message(String::from("handled 1"));
  probe.expect_message(String::from("handled 2"));
  let second_unhandled = unhandled_probe.receive_message();
  assert_eq!(second_unhandled.with_message::<String, _>(|message| message == "unhandled"), Some(true));
  probe.expect_message(String::from("handled 3"));

  actor.tell(String::from("handled"));
  probe.expect_message(String::from("handled 4"));
}

#[test]
fn unstashing_must_deal_with_stop() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let dead_letter_probe = kit.create_dead_letter_probe();
  let reply = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::with_stash(10, move |stash| {
    stash.stash(String::from("one"));
    stash.stash(String::from("two"));

    let reply = reply.clone();
    let stash = stash.clone();
    Behaviors::receive_partial(move |context, message: String| {
      if message == "unstash" {
        let reply = reply.clone();
        PartialReceive::Handled(stash.unstash_all(
          context,
          Behaviors::receive_message(move |unstashed: String| {
            reply.tell(unstashed);
            Behaviors::stopped()
          }),
        ))
      } else {
        PartialReceive::Handled(Behaviors::same())
      }
    })
  }));

  actor.tell(String::from("unstash"));
  probe.expect_message(String::from("one"));
  let dead_letter = dead_letter_probe.receive_message();
  assert_eq!(dead_letter.with_message::<String, _>(|message| message == "two"), Some(true));
  probe.expect_terminated(&actor);
}
