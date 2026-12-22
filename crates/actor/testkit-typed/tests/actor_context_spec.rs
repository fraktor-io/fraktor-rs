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
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorContextSpec.scala.
//
// All 22 cases from the Pekko v2.0.0 specification are ported here and run
// in an `ActorTestKit` under all five behavior decorations
// (`NormalActorContextSpec`, `TransformMessagesActorContextSpec`,
// `DeferredActorContextSpec`, `NestedDeferredActorContextSpec`,
// `InterceptActorContextSpec`), matching `ScalaTestWithActorTestKit`.

use std::{
  convert::Infallible,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, OnceLock,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageException;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, DeathPactException, PartialReceive, ReceiveTarget, Signal,
    SupervisorStrategy,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestException,
};

use crate::support::{SchedulerClock, SCHEDULER_TICK};

// An ActorContext must "be usable from Behavior.interpretMessage".
#[test]
fn an_actor_context_must_be_usable_from_behavior_interpret_message() {
  // The original only compiles this behavior and never runs it.
  fn behavior() -> Behavior<String> {
    Behaviors::try_receive(|ctx: &mut dyn ActorContext<String>, message: String| {
      behavior().interpret_message(ctx, message).map(PartialReceive::into_behavior)
    })
  }
  assert!(behavior().is_alive());
}

// `ActorSpecMessages`, the messages these cases use.
#[derive(Clone, Debug)]
enum Command {
  Ping,
  Renew(ActorRef<Event>),
  Miss,
  Fail,
  Stop,
  StopRef(ActorRef<Infallible>),
  Inert,
  Watch(ActorRef<Command>),
  UnWatch(ActorRef<Command>),
  SetTimeout(Duration),
  ReceiveTimeout,
}

#[derive(Debug, PartialEq)]
enum Event {
  Pong,
  Renewed,
  Missed,
  ReceivedSignal(Signal),
  GotChildSignal(Signal),
  ChildMade(ActorRef<Command>),
  Inert,
  TimeoutSet,
  GotReceiveTimeout,
}

/// The subclasses of `ActorContextSpec` whose decoration fraktor has.
#[derive(Clone, Copy, Debug)]
enum Decoration {
  Normal,
  Deferred,
  NestedDeferred,
  Intercept,
  TransformMessages,
}

const DECORATIONS: [Decoration; 5] = [
  Decoration::Normal,
  Decoration::Deferred,
  Decoration::NestedDeferred,
  Decoration::Intercept,
  Decoration::TransformMessages,
];

impl Decoration {
  /// `ActorContextSpec.decoration`.
  fn decorate<T: Send + 'static>(self, behavior: Behavior<T>) -> Behavior<T> {
    match self {
      | Self::Normal => behavior,
      | Self::Deferred => Behaviors::setup(move |_: &mut dyn ActorContext<T>| behavior.clone()),
      | Self::NestedDeferred => Behaviors::setup(move |_: &mut dyn ActorContext<T>| {
        let behavior = behavior.clone();
        Behaviors::setup(move |_: &mut dyn ActorContext<T>| behavior.clone())
      }),
      | Self::Intercept => Behaviors::intercept(|| Tap, behavior),
      | Self::TransformMessages => behavior.transform_messages(Some),
    }
  }

  /// The test kit of one subclass, its system named after the subclass.
  fn test_kit(self) -> ActorTestKit {
    ActorTestKit::new(&format!("{self:?}ActorContextSpec"))
  }
}

/// `InterceptActorContextSpec.tap`.
struct Tap;

impl<T: Send + 'static> BehaviorInterceptor<T> for Tap {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    target.apply(ctx, message)
  }
}

/// `Behaviors.receivePartial(onMessage).receiveSignal(onSignal)`: a message
/// `on_message` returns `None` for is unhandled.
fn receive_partial_with_signal<T: 'static>(
  on_message: impl Fn(&mut dyn ActorContext<T>, T) -> Option<Behavior<T>> + Send + Sync + 'static,
  on_signal: impl Fn(&mut dyn ActorContext<T>, &Signal) -> Behavior<T> + Send + Sync + 'static,
) -> Behavior<T> {
  Behaviors::receive_with_signal(
    move |context, message| on_message(context, message).unwrap_or_else(Behaviors::unhandled),
    on_signal,
  )
}

/// Fallible counterpart of `receive_partial_with_signal` for behaviors that
/// fail with an `ActorError` on selected messages.
fn try_receive_partial_with_signal<T: 'static>(
  on_message: impl Fn(&mut dyn ActorContext<T>, T) -> Result<Option<Behavior<T>>, ActorError> + Send + Sync + 'static,
  on_signal: impl Fn(&mut dyn ActorContext<T>, &Signal) -> Behavior<T> + Send + Sync + 'static,
) -> Behavior<T> {
  Behaviors::try_receive_with_signal(
    move |context, message| on_message(context, message).map(|opt| opt.unwrap_or_else(Behaviors::unhandled)),
    move |context, signal| Ok(on_signal(context, signal)),
  )
}

/// Mirrors Pekko's `lazy val behavior = Behaviors.receive(...).decorate`
/// without creating a reference cycle: the caller holds the returned
/// `Arc<OnceLock<...>>` alive for the test while the closure upgrades a `Weak`.
fn canonicalize_behavior(
  decoration: Decoration,
  reply: ActorRef<Event>,
) -> (Behavior<Command>, Arc<OnceLock<Behavior<Command>>>) {
  let slot: Arc<OnceLock<Behavior<Command>>> = Arc::new(OnceLock::new());
  let weak = Arc::downgrade(&slot);
  let behavior = decoration.decorate(Behaviors::receive(move |_, message| match message {
    | Command::Ping => {
      reply.tell(Event::Pong);
      Behaviors::same()
    },
    | Command::Miss => {
      reply.tell(Event::Missed);
      Behaviors::unhandled()
    },
    | Command::Renew(target) => {
      target.tell(Event::Renewed);
      weak
        .upgrade()
        .and_then(|cell| cell.get().cloned())
        .expect("lazy behavior anchor must remain alive during the test")
    },
    | other => panic!("Unexpected message: {other:?}"),
  }));
  assert!(slot.set(behavior.clone()).is_ok(), "lazy behavior slot initialized once");
  (behavior, slot)
}

fn counting_behavior(decoration: Decoration, reply: ActorRef<usize>) -> Behavior<Command> {
  decoration.decorate(Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
    let counter = Arc::new(AtomicUsize::new(0));
    let reply = reply.clone();
    Behaviors::try_receive_partial(move |_, command| match command {
      | Command::Ping => {
        let next = counter.fetch_add(1, Ordering::SeqCst) + 1;
        reply.tell(next);
        Ok(PartialReceive::Handled(Behaviors::same()))
      },
      | Command::Fail => Err(ActorError::from(TestException::new("Boom"))),
      | other => Ok(PartialReceive::Unhandled(other)),
    })
  }))
}

/// `probe.expectMessageType[ChildMade].ref`.
fn expect_child_made(probe: &TestProbe<Event>) -> ActorRef<Command> {
  match probe.receive_message() {
    | Event::ChildMade(child) => child,
    | other => panic!("Expected ChildMade, found {other:?}"),
  }
}

/// A child that stops on `Stop`.
fn stopping_child(decoration: Decoration) -> Behavior<Command> {
  decoration.decorate(Behaviors::receive_partial(|_, command| match command {
    | Command::Stop => PartialReceive::Handled(Behaviors::stopped()),
    | other => PartialReceive::Unhandled(other),
  }))
}

// An ActorContext must "canonicalize behaviors" (ActorContextSpec.scala:100-134).
#[test]
fn an_actor_context_must_canonicalize_behaviors() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let unhandled_probe = kit.create_unhandled_message_probe();
    let probe = kit.create_test_probe::<Event>();
    let (behavior, _anchor) = canonicalize_behavior(decoration, probe.actor_ref().clone());
    let actor = kit.spawn(behavior);

    actor.tell(Command::Ping);
    probe.expect_message(Event::Pong);

    actor.tell(Command::Miss);
    probe.expect_message(Event::Missed);
    let _ = unhandled_probe.receive_message();

    actor.tell(Command::Renew(probe.actor_ref().clone()));
    probe.expect_message(Event::Renewed);
    actor.tell(Command::Ping);
    probe.expect_message(Event::Pong);
  }
}

// An ActorContext must "correctly wire the lifecycle hook" (ActorContextSpec.scala:136-157).
#[test]
fn an_actor_context_must_correctly_wire_the_lifecycle_hook() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();

    let internal = decoration.decorate(try_receive_partial_with_signal(
      |_, command| match command {
        | Command::Fail => Err(ActorError::from(TestException::new("Boom"))),
        | _ => Ok(None),
      },
      move |_, signal| {
        reply.tell(Event::ReceivedSignal(signal.clone()));
        Behaviors::same()
      },
    ));

    let behavior = Behaviors::supervise(internal).on_failure_any(SupervisorStrategy::restart());
    let actor = kit.spawn(behavior);
    LoggingTestKit::error_cause::<TestException>().expect(kit.system(), || {
      actor.tell(Command::Fail);
    });
    probe.expect_message(Event::ReceivedSignal(Signal::PreRestart));
  }
}

#[test]
fn an_actor_context_must_signal_post_stop_after_voluntary_termination() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();
    let behavior = decoration.decorate(receive_partial_with_signal(
      |_, command| matches!(command, Command::Stop).then(Behaviors::stopped),
      move |_, signal| {
        reply.tell(Event::ReceivedSignal(signal.clone()));
        Behaviors::same()
      },
    ));

    let actor = kit.spawn(behavior);
    actor.tell(Command::Stop);
    probe.expect_message(Event::ReceivedSignal(Signal::PostStop));
  }
}

// An ActorContext must "restart and stop a child actor" (ActorContextSpec.scala:179-225).
#[test]
fn an_actor_context_must_restart_and_stop_a_child_actor() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let child_msg_reply = probe.actor_ref().clone();
    let child_sig_reply = probe.actor_ref().clone();

    let child: Behavior<Command> = decoration.decorate(try_receive_partial_with_signal(
      move |_, command| match command {
        | Command::Fail => Err(ActorError::from(TestException::new("Boom"))),
        | Command::Ping => {
          child_msg_reply.tell(Event::Pong);
          Ok(Some(Behaviors::same()))
        },
        | _ => Ok(None),
      },
      move |_, signal| {
        child_sig_reply.tell(Event::GotChildSignal(signal.clone()));
        Behaviors::stopped()
      },
    ));

    let parent_reply = probe.actor_ref().clone();
    let parent = Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
      let child_ref =
        context.spawn_anonymous(Behaviors::supervise(child.clone()).on_failure_any(SupervisorStrategy::restart()));
      context.watch(&child_ref);
      parent_reply.tell(Event::ChildMade(child_ref));
      let sig_reply = parent_reply.clone();
      decoration.decorate(receive_partial_with_signal(
        |context, command| match command {
          | Command::StopRef(actor) => {
            context.stop(&actor);
            Some(Behaviors::same())
          },
          | _ => None,
        },
        move |_, signal| {
          sig_reply.tell(Event::ReceivedSignal(signal.clone()));
          Behaviors::stopped()
        },
      ))
    });

    let parent_ref = kit.spawn(parent);
    let child_ref = expect_child_made(&probe);
    LoggingTestKit::error_cause::<TestException>().expect(kit.system(), || {
      child_ref.tell(Command::Fail);
    });
    probe.expect_message(Event::GotChildSignal(Signal::PreRestart));
    child_ref.tell(Command::Ping);
    probe.expect_message(Event::Pong);
    parent_ref.tell(Command::StopRef(child_ref.to_nothing()));
    probe.expect_terminated_within(&child_ref, kit.test_kit_settings().default_timeout());
  }
}

#[test]
fn an_actor_context_must_stop_a_child_actor() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();

    let child: Behavior<Command> = decoration.decorate(Behaviors::empty());
    let parent = decoration.decorate(Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
      let child_ref = context.spawn_anonymous(child.clone());
      context.watch(&child_ref);
      reply.tell(Event::ChildMade(child_ref));
      let reply = reply.clone();
      receive_partial_with_signal(
        |context, command| match command {
          | Command::StopRef(actor) => {
            context.stop(&actor);
            Some(Behaviors::same())
          },
          | _ => None,
        },
        move |_, signal| {
          reply.tell(Event::ReceivedSignal(signal.clone()));
          Behaviors::stopped()
        },
      )
    }));
    let parent_ref = kit.spawn(parent);
    let child_ref = expect_child_made(&probe);
    parent_ref.tell(Command::StopRef(child_ref.to_nothing()));
    probe.expect_terminated_within(&child_ref, kit.test_kit_settings().default_timeout());
  }
}

// An ActorContext must "reset behavior upon restart" (ActorContextSpec.scala:255-279).
#[test]
fn an_actor_context_must_reset_behavior_upon_restart() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<usize>();
    let internal = counting_behavior(decoration, probe.actor_ref().clone());
    let behavior = Behaviors::supervise(internal).on_failure_any(SupervisorStrategy::restart());
    let actor = kit.spawn(behavior);

    actor.tell(Command::Ping);
    probe.expect_message(1);
    LoggingTestKit::error_cause::<TestException>().expect(kit.system(), || {
      actor.tell(Command::Fail);
    });
    actor.tell(Command::Ping);
    probe.expect_message(1);
  }
}

// An ActorContext must "not reset behavior upon resume" (ActorContextSpec.scala:281-305).
#[test]
fn an_actor_context_must_not_reset_behavior_upon_resume() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<usize>();
    let internal = counting_behavior(decoration, probe.actor_ref().clone());
    let behavior = Behaviors::supervise(internal).on_failure_any(SupervisorStrategy::resume());
    let actor = kit.spawn(behavior);

    actor.tell(Command::Ping);
    probe.expect_message(1);
    LoggingTestKit::error_cause::<TestException>().expect(kit.system(), || {
      actor.tell(Command::Fail);
    });
    actor.tell(Command::Ping);
    probe.expect_message(2);
  }
}

// An ActorContext must "stop upon stop" (ActorContextSpec.scala:307-347).
#[test]
fn an_actor_context_must_stop_upon_stop() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let target_msg_reply = probe.actor_ref().clone();
    let target_sig_reply = probe.actor_ref().clone();

    let behavior = decoration.decorate(try_receive_partial_with_signal(
      move |_, command| match command {
        | Command::Ping => {
          target_msg_reply.tell(Event::Pong);
          Ok(Some(Behaviors::same()))
        },
        | Command::Fail => Err(ActorError::from(TestException::new("boom"))),
        | _ => Ok(None),
      },
      move |_, signal| match signal {
        | Signal::PostStop => {
          target_sig_reply.tell(Event::ReceivedSignal(Signal::PostStop));
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      },
    ));
    let actor_to_watch = kit.spawn(behavior);

    let watched = actor_to_watch.clone();
    let watcher_msg_reply = probe.actor_ref().clone();
    let watcher_sig_reply = probe.actor_ref().clone();
    let watcher = kit.spawn(decoration.decorate(receive_partial_with_signal(
      move |context, command| match command {
        | Command::Ping => {
          context.watch(&watched);
          watcher_msg_reply.tell(Event::Pong);
          Some(Behaviors::same())
        },
        | _ => None,
      },
      move |_, signal| {
        watcher_sig_reply.tell(Event::ReceivedSignal(signal.clone()));
        Behaviors::same()
      },
    )));

    actor_to_watch.tell(Command::Ping);
    probe.expect_message(Event::Pong);
    watcher.tell(Command::Ping);
    probe.expect_message(Event::Pong);
    LoggingTestKit::error_cause::<TestException>().expect(kit.system(), || {
      actor_to_watch.tell(Command::Fail);
    });
    probe.expect_message(Event::ReceivedSignal(Signal::PostStop));
    probe.expect_terminated_within(&actor_to_watch, kit.test_kit_settings().default_timeout());
  }
}

#[test]
fn an_actor_context_must_not_stop_non_child_actor() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();
    let victim = kit.spawn(Behaviors::empty::<Command>());
    let actor = kit.spawn(decoration.decorate(Behaviors::receive_partial(move |context, command| match command {
      | Command::Ping => {
        reply.tell(Event::Pong);
        PartialReceive::Handled(Behaviors::same())
      },
      | Command::StopRef(actor) => {
        let thrown = panic::catch_unwind(AssertUnwindSafe(|| {
          context.stop(&actor);
          reply.tell(Event::Pong);
        }));
        assert!(thrown.is_err(), "stopping a non-child did not fail");
        reply.tell(Event::Missed);
        PartialReceive::Handled(Behaviors::same())
      },
      | other => PartialReceive::Unhandled(other),
    })));
    actor.tell(Command::Ping);
    probe.expect_message(Event::Pong);
    actor.tell(Command::StopRef(victim.to_nothing()));
    probe.expect_message(Event::Missed);
    actor.tell(Command::Ping);
    probe.expect_message(Event::Pong);
  }
}

#[test]
fn an_actor_context_must_watch_a_child_actor_before_its_termination() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();
    let child = stopping_child(decoration);
    kit.spawn(decoration.decorate(Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
      let child_ref = context.spawn(child.clone(), "A");
      context.watch(&child_ref);
      reply.tell(Event::ChildMade(child_ref));
      let on_message = reply.clone();
      let on_signal = reply.clone();
      receive_partial_with_signal(
        move |_, command| {
          matches!(command, Command::Ping).then(|| {
            on_message.tell(Event::Pong);
            Behaviors::same()
          })
        },
        move |_, signal| {
          on_signal.tell(Event::ReceivedSignal(signal.clone()));
          Behaviors::same()
        },
      )
    })));
    let child_ref = expect_child_made(&probe);
    child_ref.tell(Command::Stop);
    probe.expect_terminated_within(&child_ref, kit.test_kit_settings().default_timeout());
  }
}

/// The parent of `watch a child actor after its termination` and `unwatch a
/// child actor before its termination`: it watches and unwatches what it is
/// told to, and reports every signal.
fn watching_parent(decoration: Decoration, probe: ActorRef<Event>) -> Behavior<Command> {
  let child = stopping_child(decoration);
  decoration.decorate(Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let child_ref = context.spawn(child.clone(), "A");
    probe.tell(Event::ChildMade(child_ref));
    let on_message = probe.clone();
    let on_signal = probe.clone();
    receive_partial_with_signal(
      move |context, command| match command {
        | Command::Watch(actor) => {
          context.watch(&actor);
          on_message.tell(Event::Pong);
          Some(Behaviors::same())
        },
        | Command::UnWatch(actor) => {
          context.unwatch(&actor);
          on_message.tell(Event::Pong);
          Some(Behaviors::same())
        },
        | _ => None,
      },
      move |_, signal| {
        on_signal.tell(Event::ReceivedSignal(signal.clone()));
        Behaviors::same()
      },
    )
  }))
}

#[test]
fn an_actor_context_must_watch_a_child_actor_after_its_termination() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(watching_parent(decoration, probe.actor_ref().clone()));
    let child_ref = expect_child_made(&probe);
    actor.tell(Command::Watch(child_ref.clone()));
    probe.expect_message(Event::Pong);
    child_ref.tell(Command::Stop);
    probe.expect_terminated_within(&child_ref, kit.test_kit_settings().default_timeout());
    actor.tell(Command::Watch(child_ref.clone()));
    probe.expect_terminated_within(&child_ref, kit.test_kit_settings().default_timeout());
  }
}

#[test]
fn an_actor_context_must_unwatch_a_child_actor_before_its_termination() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(watching_parent(decoration, probe.actor_ref().clone()));
    let child_ref = expect_child_made(&probe);
    actor.tell(Command::Watch(child_ref.clone()));
    probe.expect_message(Event::Pong);
    actor.tell(Command::UnWatch(child_ref.clone()));
    probe.expect_message(Event::Pong);
    child_ref.tell(Command::Stop);
    probe.expect_no_message_within(kit.test_kit_settings().dilated(Duration::from_millis(40)));
  }
}

// An ActorContext must "terminate upon not handling Terminated" (ActorContextSpec.scala:483-533).
#[test]
fn an_actor_context_must_terminate_upon_not_handling_terminated() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Event>();
    let child_sig_reply = probe.actor_ref().clone();

    let child = decoration.decorate(receive_partial_with_signal(
      |_, command| matches!(command, Command::Stop).then(Behaviors::stopped),
      move |_, signal| {
        child_sig_reply.tell(Event::GotChildSignal(signal.clone()));
        Behaviors::same()
      },
    ));

    let parent_reply = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
      let child_ref = context.spawn(child.clone(), "A");
      context.watch(&child_ref);
      parent_reply.tell(Event::ChildMade(child_ref));
      let on_msg_reply = parent_reply.clone();
      let on_sig_reply = parent_reply.clone();
      receive_partial_with_signal(
        move |_, command| match command {
          | Command::Inert => {
            on_msg_reply.tell(Event::Inert);
            let inert_sig_reply = on_msg_reply.clone();
            Some(Behaviors::receive_with_signal(
              |_, _| Behaviors::unhandled(),
              move |_, signal| match signal {
                | Signal::Terminated(_) => Behaviors::unhandled(),
                | other => {
                  inert_sig_reply.tell(Event::ReceivedSignal(other.clone()));
                  Behaviors::same()
                },
              },
            ))
          },
          | _ => None,
        },
        move |_, signal| {
          on_sig_reply.tell(Event::ReceivedSignal(signal.clone()));
          Behaviors::same()
        },
      )
    })));

    let child_ref = expect_child_made(&probe);
    actor.tell(Command::Inert);
    probe.expect_message(Event::Inert);
    LoggingTestKit::error_cause::<DeathPactException>().expect(kit.system(), || {
      child_ref.tell(Command::Stop);
      probe.expect_message(Event::GotChildSignal(Signal::PostStop));
      probe.expect_message(Event::ReceivedSignal(Signal::PostStop));
      probe.expect_terminated_within(&actor, kit.test_kit_settings().default_timeout());
    });
  }
}

// An ActorContext must "return the right context info" (ActorContextSpec.scala:535-548).
#[test]
fn an_actor_context_must_return_the_right_context_info() {
  type Info = (String, Address, ActorPath, ActorRef<String>);
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Info>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::receive_partial(move |context, message: String| {
      if message == "info" {
        let system = context.system();
        reply.tell((system.name().to_owned(), system.address().clone(), system.path().clone(), context.self_ref()));
        PartialReceive::Handled(Behaviors::same())
      } else {
        PartialReceive::Unhandled(message)
      }
    })));
    actor.tell(String::from("info"));
    let expected = (kit.system().name().to_owned(), kit.system().address().clone(), kit.system().path().clone(), actor);
    probe.expect_message(expected);
  }
}

#[test]
fn an_actor_context_must_return_right_info_about_children() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let probe = kit.create_test_probe::<Vec<ActorRef<Infallible>>>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::receive(move |context, message: String| {
      match message.as_str() {
        | "create" => {
          let _child: ActorRef<Infallible> = context.spawn(Behaviors::empty(), "B");
          reply.tell(context.child("B").into_iter().collect());
        },
        | "all" => reply.tell(context.children()),
        | name => reply.tell(context.child(name).into_iter().collect()),
      }
      Behaviors::same()
    })));
    actor.tell(String::from("create"));
    let children = probe.receive_message();
    actor.tell(String::from("A"));
    probe.expect_message(Vec::new());
    actor.tell(String::from("all"));
    probe.expect_message(children.clone());
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].path().name(), "B");
  }
}

#[test]
fn an_actor_context_must_not_have_problems_stopping_already_stopped_child() {
  let kit = ActorTestKit::new("ActorContextSpec");
  let probe = kit.create_test_probe::<Event>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let child: ActorRef<Command> = context.spawn_anonymous(Behaviors::empty());
    reply.tell(Event::ChildMade(child));
    let reply = reply.clone();
    Behaviors::receive_partial(move |context, command| match command {
      | Command::StopRef(actor) => {
        context.stop(&actor);
        reply.tell(Event::Pong);
        PartialReceive::Handled(Behaviors::same())
      },
      | other => PartialReceive::Unhandled(other),
    })
  }));
  let child = expect_child_made(&probe);
  actor.tell(Command::StopRef(child.to_nothing()));
  probe.expect_message(Event::Pong);
  actor.tell(Command::StopRef(child.to_nothing()));
  probe.expect_message(Event::Pong);
}

// An ActorContext must "set small receive timeout" (ActorContextSpec.scala:578-595).
#[test]
fn an_actor_context_must_set_small_receive_timeout() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let timeout = kit.test_kit_settings().dilated(Duration::from_nanos(1));
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::receive_partial(move |context, command| match command {
      | Command::ReceiveTimeout => {
        reply.tell(Event::GotReceiveTimeout);
        PartialReceive::Handled(Behaviors::same())
      },
      | Command::SetTimeout(duration) => {
        context.set_receive_timeout(duration, Command::ReceiveTimeout);
        reply.tell(Event::TimeoutSet);
        PartialReceive::Handled(Behaviors::same())
      },
      | other => PartialReceive::Unhandled(other),
    })));
    actor.tell(Command::SetTimeout(timeout));
    probe.expect_message(Event::TimeoutSet);
    probe.expect_message(Event::GotReceiveTimeout);
  }
}

/// `Duration(duration)` of the durations "set large receive timeout" sends.
fn parse_duration(text: &str) -> Duration {
  match text {
    | "1 minute" => Duration::from_secs(60),
    | other => panic!("unexpected duration {other}"),
  }
}

// An ActorContext must "set large receive timeout" (ActorContextSpec.scala:597-622).
#[test]
fn an_actor_context_must_set_large_receive_timeout() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let settings = kit.test_kit_settings();
    let scheduled_after = settings.dilated(Duration::from_secs(1));
    let probe = kit.create_test_probe::<String>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::receive_partial(move |context, message: String| {
      match message.as_str() {
        | "schedule" => {
          context.schedule_once(scheduled_after, &reply, String::from("scheduled"));
        },
        | "ping" => reply.tell(String::from("pong")),
        | "receive timeout" => reply.tell(String::from("received timeout")),
        | duration => {
          context.set_receive_timeout(settings.dilated(parse_duration(duration)), String::from("receive timeout"));
          reply.tell(String::from("timeout set"));
        },
      }
      PartialReceive::Handled(Behaviors::same())
    })));
    actor.tell(String::from("1 minute"));
    probe.expect_message(String::from("timeout set"));
    actor.tell(String::from("schedule"));
    probe.expect_message(String::from("scheduled"));
    actor.tell(String::from("ping"));
    probe.expect_message(String::from("pong"));
  }
}

// An ActorContext must "schedule a message" (ActorContextSpec.scala:625-637).
#[test]
fn an_actor_context_must_schedule_a_message() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let delay = kit.test_kit_settings().dilated(Duration::from_nanos(1));
    let probe = kit.create_test_probe::<Event>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::receive_partial(move |context, command| match command {
      | Command::Ping => {
        let _cancellable = context.schedule_once(delay, &reply, Event::Pong);
        PartialReceive::Handled(Behaviors::same())
      },
      | other => PartialReceive::Unhandled(other),
    })));
    actor.tell(Command::Ping);
    probe.expect_message(Event::Pong);
  }
}

// An ActorContext must "create a named adapter" (ActorContextSpec.scala:639-660).
#[test]
fn an_actor_context_must_create_a_named_adapter() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let messages = kit.create_test_probe::<(ActorRef<String>, String)>();
    let probe = kit.create_test_probe::<ActorRef<String>>();
    let messages_ref = messages.actor_ref().clone();
    let probe_ref = probe.actor_ref().clone();
    let actor = kit.spawn(decoration.decorate(Behaviors::receive_partial(move |context, message: String| {
      if message == "message" {
        messages_ref.tell((context.self_ref(), "received message".to_owned()));
        PartialReceive::Handled(Behaviors::same())
      } else {
        probe_ref.tell(context.spawn_message_adapter_named(|s: String| s, &message));
        PartialReceive::Handled(Behaviors::same())
      }
    })));
    let adapter_name = "hello";
    actor.tell(adapter_name.to_owned());
    let adapter = probe.receive_message();
    assert!(
      adapter.path().name().contains(adapter_name),
      "adapter path name `{}` must include `{adapter_name}`",
      adapter.path().name()
    );
    adapter.tell("message".to_owned());
    messages.expect_message((actor, "received message".to_owned()));
  }
}

// An ActorContext must "not allow null messages" (ActorContextSpec.scala:662-669).
//
// Pekko's `actor ! null` throws before delivery. A Rust message cannot be
// null, so the test sends `None` through `try_tell`, which refuses it with
// the same exception.
#[test]
fn an_actor_context_must_not_allow_null_messages() {
  for decoration in DECORATIONS {
    let kit = decoration.test_kit();
    let actor: ActorRef<String> = kit.spawn(decoration.decorate(Behaviors::empty()));
    let error = actor.try_tell(None).expect_err("a None message is refused");
    assert_eq!(error, InvalidMessageException::null_message());
    assert_eq!(error.to_string(), "[null] is not an allowed message");
  }
}

// #1967 (1/2): Behaviors::with_timers must run on the real ActorSystem via
// ActorContextAdapter (Pekko ActorContextImpl.scala:117-126, TimerSchedulerImpl.scala).
#[test]
fn an_actor_context_with_timers_delivers_single_timer_in_real_system() {
  let kit = ActorTestKit::new("RealSystemTimersSpec");
  let delay = kit.test_kit_settings().dilated(Duration::from_millis(10));
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::with_timers(move |timers| {
    timers.start_single_timer("k", String::from("tick"), delay);
    let reply = reply.clone();
    Behaviors::receive_message(move |msg: String| {
      reply.tell(msg);
      Behaviors::same()
    })
  }));

  probe.expect_message(String::from("tick"));
}

// #1967 (2/2): ActorContext::schedule_once must schedule on the real
// ActorSystem via ActorContextAdapter (Pekko ActorContextAdapter.scala:139).
#[test]
fn an_actor_context_schedule_once_delivers_message_in_real_system() {
  let kit = ActorTestKit::new("RealSystemScheduleOnceSpec");
  let delay = kit.test_kit_settings().dilated(Duration::from_millis(10));
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let _cancellable = context.schedule_once(delay, &reply, String::from("scheduled"));
    Behaviors::empty()
  }));

  probe.expect_message(String::from("scheduled"));
}

// #1967: a cancelled `schedule_once` sends nothing, as the reservation of
// Pekko's `ActorContextAdapter.scheduleOnce` (ActorContextAdapter.scala:139)
// drops its message once cancelled.
#[test]
fn an_actor_context_schedule_once_cancelled_sends_nothing_in_real_system() {
  let kit = ActorTestKit::new("RealSystemScheduleOnceCancelSpec");
  // The clock stands still between the reservation and its cancellation, so the
  // reservation cannot come due first however long the thread is paused.
  let clock = SchedulerClock::install(&kit);
  let cancelled_delay = Duration::from_millis(20);
  let after_delay = Duration::from_millis(40);
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let cancellable = context.schedule_once(cancelled_delay, &reply, String::from("cancelled"));
    assert!(cancellable.cancel());
    context.schedule_once(after_delay, &reply, String::from("after"));
    Behaviors::empty()
  }));
  let system = kit.system().classic().downgrade();
  system.run_until_idle();

  // Both deadlines pass, the cancelled one first.
  clock.elapse(&kit, after_delay + SCHEDULER_TICK);
  system.run_until_idle();
  probe.expect_message(String::from("after"));
  probe.expect_no_message_within(Duration::ZERO);
}
