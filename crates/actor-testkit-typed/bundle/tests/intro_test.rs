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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/IntroTest.java`.
//!
//! Upstream only compiles its samples; their `main` methods need a person to
//! read the log. The port runs each sample on a real system and reads the log
//! and the messages of the actors.

mod support {
  mod chat_room;
  #[expect(dead_code, reason = "the module also names the thread of its caller")]
  mod dispatching;
  mod hello_world;

  pub(crate) use chat_room::{
    assert_demo_ends_after_the_post, assert_denied_gabbler_stops, assert_posts_reach_every_client, session_name,
    MessagePosted, PostMessage, RoomCommand, SessionCommand, SessionEvent,
  };
  pub(crate) use dispatching::{dispatchers, setup};
  pub(crate) use hello_world::{hello_world, Greet, Greeted};
}

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::DispatcherSelector,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestKitSettings,
};

use support::{
  assert_demo_ends_after_the_post, assert_denied_gabbler_stops, assert_posts_reach_every_client, dispatchers,
  hello_world, session_name, setup, Greet, Greeted, MessagePosted, PostMessage, RoomCommand, SessionCommand,
  SessionEvent,
};

/// `HelloWorldBot` (`IntroTest.java:85-114`).
fn hello_world_bot(max: u32) -> Behavior<Greeted> {
  Behaviors::setup(move |_| {
    Behaviors::receive_mut(0, move |greeting_counter: &mut u32, context, Greeted { whom, from }| {
      *greeting_counter += 1;
      context.log().info(&format!("Greeting {greeting_counter} for {whom}"));
      if *greeting_counter == max {
        Behaviors::stopped()
      } else {
        from.tell(Greet { whom, reply_to: context.self_ref() });
        Behaviors::same()
      }
    })
  })
}

struct SayHello(&'static str);

/// `HelloWorldMain` (`IntroTest.java:120-157`).
fn hello_world_main() -> Behavior<SayHello> {
  Behaviors::setup(|context| {
    let greeter = context.spawn(hello_world(), "greeter");

    Behaviors::receive(move |context, SayHello(name)| {
      let reply_to = context.spawn(hello_world_bot(3), name);
      greeter.tell(Greet { whom: name.to_owned(), reply_to });
      Behaviors::same()
    })
  })
}

/// `CustomDispatchersExample.HelloWorldMain` (`IntroTest.java:164-199`). Upstream
/// leaves `createReceive` out, so no message reaches the greeter; the port
/// hands the greeter to `spawned` instead.
fn hello_world_main_with_dispatchers(spawned: ActorRef<ActorRef<Greet>>) -> Behavior<SayHello> {
  Behaviors::setup(move |context: &mut dyn ActorContext<SayHello>| {
    let dispatcher_path = "pekko.actor.default-blocking-io-dispatcher";
    let greeter_props = DispatcherSelector::from_config(dispatcher_path);
    spawned.tell(context.spawn_with_props(hello_world(), "greeter", greeter_props));
    Behaviors::empty()
  })
}

/// `ChatRoom.chatRoom` (`IntroTest.java:308-336`).
fn chat_room(sessions: Vec<ActorRef<SessionCommand>>) -> Behavior<RoomCommand> {
  Behaviors::receive(move |context, command| match command {
    | RoomCommand::GetSession { screen_name, reply_to: client } => {
      let name = session_name(&screen_name);
      let session = context.spawn(session(context.self_ref(), screen_name, client.clone()), &name);
      // narrow to only expose PostMessage
      client.tell(SessionEvent::SessionGranted { handle: session.narrow() });
      let mut new_sessions = sessions.clone();
      new_sessions.push(session);
      chat_room(new_sessions)
    },
    | RoomCommand::PublishSessionMessage(posted) => {
      for session in &sessions {
        session.tell(SessionCommand::NotifyClient(posted.clone()));
      }
      Behaviors::same()
    },
  })
}

/// `ChatRoom.Session` (`IntroTest.java:338-360`).
fn session(
  room: ActorRef<RoomCommand>,
  screen_name: String,
  client: ActorRef<SessionEvent>,
) -> Behavior<SessionCommand> {
  Behaviors::receive_message_with_same(move |command| match command {
    // from client, publish to others via the room
    | SessionCommand::PostMessage(PostMessage { message }) => {
      room.tell(RoomCommand::PublishSessionMessage(MessagePosted { screen_name: screen_name.clone(), message }));
    },
    // published from the room
    | SessionCommand::NotifyClient(posted) => client.tell(SessionEvent::MessagePosted(posted)),
  })
}

// `HelloWorldMain` as `main` runs it (IntroTest.java:203-214). The wait for the
// greetings stands for the sleep of 3 seconds.
#[test]
fn each_bot_stops_after_three_greetings() {
  let system = ActorSystem::new(hello_world_main(), "hello", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  let log = Arc::new(Mutex::new(Vec::new()));
  let recorder = Arc::clone(&log);

  LoggingTestKit::info("Greeting ")
    .with_occurrences(6)
    .with_custom(move |event| {
      recorder.lock().expect("lock log").extend(event.message().map(str::to_owned));
      true
    })
    .expect(&system, || {
      LoggingTestKit::info("Hello World!").with_occurrences(3).expect(&system, || {
        LoggingTestKit::info("Hello Pekko!").with_occurrences(3).expect(&system, || {
          system.tell(SayHello("World"));
          system.tell(SayHello("Pekko"));
        });
      });
    });

  // a path without a live actor resolves to a reference with the undefined uid
  let resolver = ActorRefResolver::get(&system);
  let probe = TestProbe::<()>::new(&system);
  for name in ["World", "Pekko"] {
    let bot = format!("{}/{name}", system.path());
    probe.await_assert_default(|| assert_eq!(resolver.resolve_actor_ref::<Greeted>(&bot).uid(), 0, "{name} runs"));
  }
  system.terminate().await_result(TestKitSettings::new().default_actor_system_shutdown_timeout());

  let log = log.lock().expect("lock log");
  for name in ["World", "Pekko"] {
    let greetings: Vec<_> = log.iter().filter(|message| message.ends_with(name)).cloned().collect();
    assert_eq!(greetings, [1, 2, 3].map(|n| format!("Greeting {n} for {name}")));
  }
}

// `CustomDispatchersExample` (IntroTest.java:162-201).
#[test]
fn the_greeter_runs_on_the_dispatcher_of_its_props() {
  let mut kit = ActorTestKit::with_setup("hello", setup(dispatchers()));
  let spawned = kit.create_test_probe::<ActorRef<Greet>>();
  let greeted = kit.create_test_probe::<Greeted>();
  kit.spawn(hello_world_main_with_dispatchers(spawned.actor_ref().clone()));
  let greeter = spawned.receive_message();

  LoggingTestKit::info("Hello World!")
    .with_custom(|event| {
      event.thread_name().is_some_and(|name| name.starts_with("hello-pekko.actor.default-blocking-io-dispatcher-"))
    })
    .expect(kit.system(), || {
      greeter.tell(Greet { whom: "World".to_owned(), reply_to: greeted.actor_ref().clone() });
    });
  greeted.expect_message(Greeted { whom: "World".to_owned(), from: greeter });
  kit.shutdown_test_kit();
}

// `ChatRoom` (IntroTest.java:217-361).
#[test]
fn a_post_reaches_the_clients_of_all_sessions() {
  assert_posts_reach_every_client(chat_room(Vec::new()));
}

// `Gabbler.onSessionDenied` (IntroTest.java:385-388).
#[test]
fn a_gabbler_stops_when_its_session_is_denied() {
  assert_denied_gabbler_stops();
}

// `Main` (IntroTest.java:406-424).
#[test]
fn the_demo_ends_after_the_gabbler_saw_its_post() {
  assert_demo_ends_after_the_post(chat_room(Vec::new()));
}
