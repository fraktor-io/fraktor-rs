// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Real-system (`ActorTestKit`) tests for `ActorContext` methods that are
//! otherwise only reached indirectly through stash or timer helpers (#2039).

use std::{
  panic::{self, AssertUnwindSafe},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, UnhandledMessage},
  dispatch::DEFAULT_DISPATCHER_ID,
  event::EventClass,
  message::Message,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, FishingOutcome};

#[derive(Clone, Debug, PartialEq, Eq)]
enum TimerMsg {
  Start(ActorRef<String>),
  Tick(ActorRef<String>),
}

#[test]
fn current_behavior_returns_alive_behavior_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextCurrentBehaviorRealSystem");
  let probe = kit.create_test_probe::<bool>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<bool>| {
    let alive = ctx.current_behavior().is_alive();
    reply_to.tell(alive);
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  assert!(probe.expect_message(true));
  kit.shutdown_test_kit();
}

#[test]
fn on_unhandled_publishes_unhandled_message_to_event_stream_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextOnUnhandledRealSystem");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let weak = kit.system().classic().downgrade();
  let subscriber = weak.function_ref("unhandled-subscriber", move |_: Option<&ClassicActorRef>, message: Message| {
    if message.downcast_ref::<UnhandledMessage>().is_some() {
      probe_ref.tell("unhandled".to_owned());
    }
  });
  let event_stream = kit.system().classic().event_stream();
  event_stream.subscribe(Some(subscriber.clone()), EventClass::of::<UnhandledMessage>());

  let actor = kit.spawn(Behaviors::receive(|ctx, message: String| {
    ctx.on_unhandled(message);
    Behaviors::same()
  }));

  actor.tell("dropped".to_owned());
  assert_eq!(probe.expect_message("unhandled".to_owned()), "unhandled");
  event_stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();
}

#[test]
fn send_to_dead_letters_delivers_dead_letter_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextSendToDeadLettersRealSystem");
  let dead_letters = kit.create_dead_letter_probe();

  let actor = kit.spawn(Behaviors::receive(|ctx, message: String| {
    ctx.send_to_dead_letters(message);
    Behaviors::same()
  }));

  actor.tell("lost".to_owned());
  let _letter = dead_letters.receive_message();
  kit.shutdown_test_kit();
}

#[test]
fn keep_and_forget_behavior_on_failure_tracks_outermost_slot_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextFailureBehaviorSlotRealSystem");
  let probe = kit.create_test_probe::<(bool, bool, bool)>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<(bool, bool, bool)>| {
    let current = ctx.current_behavior();
    let first = ctx.keep_behavior_on_failure(&current);
    let second = ctx.keep_behavior_on_failure(&current);
    ctx.forget_behavior_on_failure();
    let after_forget = ctx.keep_behavior_on_failure(&current);
    ctx.forget_behavior_on_failure();
    reply_to.tell((first, second, after_forget));
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  assert_eq!(probe.expect_message((true, false, true)), (true, false, true));
  kit.shutdown_test_kit();
}

#[test]
fn timer_scheduler_fires_scheduled_message_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextTimerSchedulerRealSystem");
  let probe = kit.create_test_probe::<String>();

  let actor = kit.spawn(Behaviors::receive(|ctx, message: TimerMsg| match message {
    | TimerMsg::Start(reply_to) => {
      ctx.timer_scheduler().start_single_timer("tick", TimerMsg::Tick(reply_to), Duration::from_millis(10));
      Behaviors::same()
    },
    | TimerMsg::Tick(reply_to) => {
      reply_to.tell("ticked".to_owned());
      Behaviors::same()
    },
  }));

  actor.tell(TimerMsg::Start(probe.actor_ref().clone()));
  assert_eq!(probe.expect_message("ticked".to_owned()), "ticked");
  kit.shutdown_test_kit();
}

#[test]
fn system_exposes_name_address_and_guardian_path_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextSystemRealSystem");
  let probe = kit.create_test_probe::<(String, Address, String, bool)>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<(String, Address, String, bool)>| {
    let sys = ctx.system();
    reply_to.tell((
      sys.name().to_owned(),
      sys.address().clone(),
      sys.path().to_string_without_address(),
      sys.is_terminated(),
    ));
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  let (name, address, guardian_path, terminated) = probe.receive_message();
  assert_eq!(name, "ActorContextSystemRealSystem");
  assert_eq!(address, Address::new("pekko", "ActorContextSystemRealSystem"));
  assert_eq!(guardian_path, "/user");
  assert!(!terminated);
  kit.shutdown_test_kit();
}

#[test]
fn spawn_with_props_and_spawn_anonymous_with_props_start_children_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextSpawnWithPropsRealSystem");
  let probe = kit.create_test_probe::<String>();

  let parent = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<String>| {
    let named_props = Props::empty().with_dispatcher_from_config(DEFAULT_DISPATCHER_ID);
    let anon_props = Props::empty().with_dispatcher_same_as_parent();
    let named = ctx.spawn_with_props(
      Behaviors::receive_message(|(label, out): (String, ActorRef<String>)| {
        out.tell(label);
        Behaviors::same()
      }),
      "named-with-props",
      named_props,
    );
    let anon = ctx.spawn_anonymous_with_props(
      Behaviors::receive_message(|(label, out): (String, ActorRef<String>)| {
        out.tell(label);
        Behaviors::same()
      }),
      anon_props,
    );
    named.tell(("named".to_owned(), reply_to.clone()));
    anon.tell(("anon".to_owned(), reply_to));
    Behaviors::same()
  }));

  parent.tell(probe.actor_ref().clone());
  let mut got = vec![probe.receive_message(), probe.receive_message()];
  got.sort();
  assert_eq!(got, vec!["anon".to_owned(), "named".to_owned()]);
  kit.shutdown_test_kit();
}

#[test]
fn spawn_with_props_refuses_unknown_dispatcher_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextUnknownDispatcherRealSystem");
  let probe = kit.create_test_probe::<bool>();

  let parent = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<bool>| {
    let bad_props = Props::from(DispatcherSelector::from_config("nonexistent-dispatcher"));
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _ = ctx.spawn_with_props(Behaviors::empty::<()>(), "bad-child", bad_props);
    }));
    reply_to.tell(outcome.is_err());
    Behaviors::same()
  }));

  parent.tell(probe.actor_ref().clone());
  assert!(probe.expect_message(true), "unknown dispatcher config path must be refused at spawn");
  kit.shutdown_test_kit();
}

#[derive(Debug, PartialEq, Eq)]
enum NonCloneCommand {
  Ping(u32),
  Pong(u32),
  Unhandled(u32),
  EmptyUnhandled(u32),
}

fn non_clone_ping(monitor: ActorRef<String>) -> Behavior<NonCloneCommand> {
  Behaviors::receive_partial(move |ctx: &mut dyn ActorContext<NonCloneCommand>, msg| match msg {
    | NonCloneCommand::Ping(id) => {
      monitor.tell(format!("ping:{id}"));
      Some(Behaviors::same())
    },
    | NonCloneCommand::Pong(id) => {
      monitor.tell(format!("forward-pong:{id}"));
      Some(ctx.delegate(non_clone_pong(monitor.clone()), NonCloneCommand::Pong(id)))
    },
    | NonCloneCommand::EmptyUnhandled(id) => {
      monitor.tell(format!("forward-empty:{id}"));
      Some(ctx.delegate(Behaviors::empty(), NonCloneCommand::EmptyUnhandled(id)))
    },
    | NonCloneCommand::Unhandled(_) => None,
  })
}

fn non_clone_pong(monitor: ActorRef<String>) -> Behavior<NonCloneCommand> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<NonCloneCommand>, msg| match msg {
    | NonCloneCommand::Ping(id) => {
      monitor.tell(format!("forward-ping:{id}"));
      ctx.delegate(non_clone_ping(monitor.clone()), NonCloneCommand::Ping(id))
    },
    | NonCloneCommand::Pong(id) => {
      monitor.tell(format!("pong:{id}"));
      Behaviors::same()
    },
    | NonCloneCommand::Unhandled(id) => {
      monitor.tell(format!("forward-unhandled:{id}"));
      ctx.delegate(non_clone_ping(monitor.clone()), NonCloneCommand::Unhandled(id))
    },
    | NonCloneCommand::EmptyUnhandled(id) => {
      monitor.tell(format!("forward-empty:{id}"));
      ctx.delegate(Behaviors::empty(), NonCloneCommand::EmptyUnhandled(id))
    },
  })
}

#[test]
fn delegate_works_for_non_clone_message_protocol() {
  let mut kit = ActorTestKit::new("ActorContextDelegateNonCloneRealSystem");
  let unhandled_probe = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<String>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |_ctx| non_clone_ping(monitor.clone())));

  actor.tell(NonCloneCommand::Pong(1));
  probe.expect_message(String::from("forward-pong:1"));
  probe.expect_message(String::from("pong:1"));

  actor.tell(NonCloneCommand::Pong(2));
  probe.expect_message(String::from("pong:2"));

  actor.tell(NonCloneCommand::Unhandled(3));
  probe.expect_message(String::from("forward-unhandled:3"));
  unhandled_probe.fish_for_message(unhandled_probe.remaining_or_default(), "unhandled non-clone", |unhandled| {
    if unhandled.recipient().path() == *actor.path() {
      FishingOutcome::Complete
    } else {
      FishingOutcome::Fail(String::from("unexpected recipient"))
    }
  });

  actor.tell(NonCloneCommand::Ping(4));
  probe.expect_message(String::from("ping:4"));

  actor.tell(NonCloneCommand::EmptyUnhandled(5));
  probe.expect_message(String::from("forward-empty:5"));
  unhandled_probe.fish_for_message(
    unhandled_probe.remaining_or_default(),
    "unhandled non-clone empty delegator",
    |unhandled| {
      if unhandled.with_message::<NonCloneCommand, _>(|cmd| *cmd == NonCloneCommand::EmptyUnhandled(5)).unwrap_or(false)
      {
        FishingOutcome::Complete
      } else {
        FishingOutcome::Fail(String::from("unexpected empty delegator unhandled message"))
      }
    },
  );
  kit.shutdown_test_kit();
}
