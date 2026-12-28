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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/MessageAdapterSpec.scala`.

use std::{
  any::{Any, TypeId},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  eventstream::DeadLetter,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

use std::any;
fn assert_dead_letter_received(dead_letter_probe: &TestProbe<DeadLetter>, expected_count: usize) {
  for _ in 0..expected_count {
    let _ = dead_letter_probe.receive_message();
  }
}

// Message adapters must "map messages inside the actor" (MessageAdapterSpec.scala:77-117).
#[test]
fn message_adapters_must_map_messages_inside_the_actor() {
  #[derive(Clone, Debug)]
  struct Ping {
    sender: ActorRef<Pong>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong {
    self_name: String,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct AnotherPong {
    self_name: String,
    adapted_in_actor: bool,
  }

  let kit = ActorTestKit::new("MessageAdapterSpec");
  let ping_pong = kit.spawn_named(
    Behaviors::receive(|context, message: Ping| {
      message.sender.tell(Pong { self_name: context.self_ref().path().name().to_owned() });
      Behaviors::same()
    }),
    "ping-pong",
  );

  let probe = kit.create_test_probe::<AnotherPong>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<AnotherPong>| {
    let self_name = context.self_ref().path().name().to_owned();
    let self_name_1 = self_name.clone();
    let reply_to = context.message_adapter(move |pong: Pong| AnotherPong {
      self_name: self_name_1.clone(),
      adapted_in_actor: pong.self_name == "ping-pong",
    });
    ping_pong.tell(Ping { sender: reply_to });

    let self_name_2 = self_name;
    let reply_to2 = context.spawn_message_adapter(move |pong: Pong| AnotherPong {
      self_name: self_name_2.clone(),
      adapted_in_actor: pong.self_name == "ping-pong",
    });
    ping_pong.tell(Ping { sender: reply_to2 });

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |another_pong| {
      reply_probe.tell(another_pong);
      Behaviors::same()
    })
  });

  kit.spawn_named(snitch, "snitch");

  let response1 = probe.receive_message();
  assert_eq!(response1, AnotherPong { self_name: "snitch".to_owned(), adapted_in_actor: true });

  let response2 = probe.receive_message();
  assert_eq!(response2, AnotherPong { self_name: "snitch".to_owned(), adapted_in_actor: true });
}

// Message adapters must "use the right adapter" (MessageAdapterSpec.scala:119-166).
#[test]
fn message_adapters_must_use_the_right_adapter() {
  #[derive(Clone, Debug)]
  enum Ping {
    Ping1(ActorRef<Pong1>),
    Ping2(ActorRef<Pong2>),
    Ping3(ActorRef<i32>),
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong1(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong2(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Response {
    One(Pong1),
    Two(Pong2),
    Three(i32),
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Wrapped {
    qualifier: String,
    response: Response,
  }

  let kit = ActorTestKit::new("MessageAdapterSpec");
  let ping_pong = kit.spawn(Behaviors::receive_message(|ping: Ping| {
    match ping {
      | Ping::Ping1(sender) => sender.tell(Pong1("hello-1".to_owned())),
      | Ping::Ping2(sender) => sender.tell(Pong2("hello-2".to_owned())),
      | Ping::Ping3(sender) => sender.tell(3),
    }
    Behaviors::same()
  }));

  let probe = kit.create_test_probe::<Wrapped>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<Wrapped>| {
    let _ =
      context.message_adapter(|pong: Pong1| Wrapped { qualifier: "wrong".to_owned(), response: Response::One(pong) });
    let reply_to1 =
      context.message_adapter(|pong: Pong1| Wrapped { qualifier: "1".to_owned(), response: Response::One(pong) });
    let reply_to2 =
      context.message_adapter(|pong: Pong2| Wrapped { qualifier: "2".to_owned(), response: Response::Two(pong) });
    let reply_to3 = context.message_adapter(|int_value: i32| Wrapped {
      qualifier: int_value.to_string(),
      response: Response::Three(int_value),
    });

    ping_pong.tell(Ping::Ping1(reply_to1));
    ping_pong.tell(Ping::Ping2(reply_to2));
    ping_pong.tell(Ping::Ping3(reply_to3));

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |wrapped| {
      reply_probe.tell(wrapped);
      Behaviors::same()
    })
  });

  kit.spawn(snitch);

  probe.expect_message(Wrapped { qualifier: "1".to_owned(), response: Response::One(Pong1("hello-1".to_owned())) });
  probe.expect_message(Wrapped { qualifier: "2".to_owned(), response: Response::Two(Pong2("hello-2".to_owned())) });
  probe.expect_message(Wrapped { qualifier: "3".to_owned(), response: Response::Three(3) });
}

// Message adapters must "not break if wrong/unknown response type" (MessageAdapterSpec.scala:168-211).
#[test]
fn message_adapters_must_not_break_if_wrong_or_unknown_response_type() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong1(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong2(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Wrapped {
    qualifier: String,
    greeting: String,
  }

  let kit = ActorTestKit::new("MessageAdapterSpec");
  let unhandled_probe = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<Wrapped>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<Wrapped>| {
    let reply_to1 = context.message_adapter_erased(
      TypeId::of::<Pong1>(),
      any::type_name::<Pong1>(),
      Arc::new(|boxed: Box<dyn Any + Send>| {
        let pong = *boxed.downcast::<Pong1>().expect("registered Pong1 adapter");
        Wrapped { qualifier: "1".to_owned(), greeting: pong.0 }
      }),
    );
    // Send a registered Pong1, then send an unregistered Pong2 through the
    // same underlying shared adapter ref (mirrors Scala `replyTo1.asInstanceOf[ActorRef[Pong2]]`),
    // then send another valid Pong1.
    reply_to1.tell(Box::new(Pong1("hello-1".to_owned())));
    reply_to1.tell(Box::new(Pong2("hello-2".to_owned())));
    reply_to1.tell(Box::new(Pong1("hello-1".to_owned())));

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |wrapped| {
      reply_probe.tell(wrapped);
      Behaviors::same()
    })
  });

  kit.spawn(snitch);

  let _ = unhandled_probe.receive_message();
  probe.expect_message(Wrapped { qualifier: "1".to_owned(), greeting: "hello-1".to_owned() });
  probe.expect_message(Wrapped { qualifier: "1".to_owned(), greeting: "hello-1".to_owned() });
}

// Message adapters must "stop when exception from adapter" (MessageAdapterSpec.scala:213-256).
#[test]
fn message_adapters_must_stop_when_exception_from_adapter() {
  #[derive(Clone, Debug)]
  struct Ping {
    sender: ActorRef<Pong>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Wrapped {
    count: usize,
    response: Pong,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Observed {
    Wrapped(Wrapped),
    Stopped,
  }

  let kit = ActorTestKit::new("MessageAdapterSpec");
  let ping_pong = kit.spawn(Behaviors::receive_message(|ping: Ping| {
    ping.sender.tell(Pong("hello".to_owned()));
    Behaviors::same()
  }));

  let probe = kit.create_test_probe::<Observed>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<Wrapped>| {
    let count = Arc::new(AtomicUsize::new(0));
    let reply_to = context.message_adapter(move |pong: Pong| {
      let n = count.fetch_add(1, Ordering::SeqCst) + 1;
      assert!(n != 3, "boom");
      Wrapped { count: n, response: pong }
    });
    for _ in 1..=4 {
      ping_pong.tell(Ping { sender: reply_to.clone() });
    }

    let reply_msg = reply_probe.clone();
    let reply_sig = reply_probe.clone();
    Behaviors::receive_with_signal(
      move |_context, wrapped| {
        reply_msg.tell(Observed::Wrapped(wrapped));
        Behaviors::same()
      },
      move |_context, signal| {
        if matches!(signal, Signal::PostStop) {
          reply_sig.tell(Observed::Stopped);
          Behaviors::same()
        } else {
          Behaviors::unhandled()
        }
      },
    )
  });

  let actor = kit.spawn(snitch);

  probe.expect_message(Observed::Wrapped(Wrapped { count: 1, response: Pong("hello".to_owned()) }));
  probe.expect_message(Observed::Wrapped(Wrapped { count: 2, response: Pong("hello".to_owned()) }));
  probe.expect_message(Observed::Stopped);
  probe.expect_terminated(&actor);
}

// Message adapters must "not catch exception thrown after adapter, when processing the message"
// (MessageAdapterSpec.scala:258-312).
#[test]
fn message_adapters_must_not_catch_exception_thrown_after_adapter_when_processing_the_message() {
  #[derive(Clone, Debug)]
  struct Ping {
    n: usize,
    sender: ActorRef<Pong>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Wrapped(Pong);

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Observed {
    Count(usize),
    Stopped,
  }

  fn behv(count: usize, probe: ActorRef<Observed>) -> Behavior<Wrapped> {
    let msg_probe = probe.clone();
    let sig_probe = probe;
    Behaviors::receive_with_signal(
      move |_context, _wrapped| {
        msg_probe.tell(Observed::Count(count));
        assert!(count != 3, "boom");
        behv(count + 1, msg_probe.clone())
      },
      move |_context, signal| {
        if matches!(signal, Signal::PostStop) {
          sig_probe.tell(Observed::Stopped);
          Behaviors::same()
        } else {
          Behaviors::unhandled()
        }
      },
    )
  }

  let kit = ActorTestKit::new("MessageAdapterSpec");
  let ping_pong = kit.spawn(Behaviors::receive_message(|ping: Ping| {
    ping.sender.tell(Pong(format!("hello-{}", ping.n)));
    Behaviors::same()
  }));

  let dead_letter_probe = kit.create_dead_letter_probe();
  let probe = kit.create_test_probe::<Observed>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<Wrapped>| {
    let reply_to = context.message_adapter(Wrapped);
    for n in 1..=5 {
      ping_pong.tell(Ping { n, sender: reply_to.clone() });
    }
    behv(1, reply_probe.clone())
  });

  let actor = kit.spawn(snitch);

  probe.expect_message(Observed::Count(1));
  probe.expect_message(Observed::Count(2));
  probe.expect_message(Observed::Count(3));
  probe.expect_message(Observed::Stopped);
  probe.expect_terminated(&actor);

  assert_dead_letter_received(&dead_letter_probe, 2);
}

// Message adapters must "redirect to DeadLetter after termination" (MessageAdapterSpec.scala:316-335).
#[test]
fn message_adapters_must_redirect_to_dead_letter_after_termination() {
  #[derive(Clone, Debug)]
  struct Ping {
    sender: ActorRef<Pong>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong(String);

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct PingReply(Pong);

  let kit = ActorTestKit::new("MessageAdapterSpec");
  let ping_probe = kit.create_test_probe::<Ping>();
  let dead_letter_probe = kit.create_dead_letter_probe();
  let ping_ref = ping_probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<PingReply>| {
    let reply_to = context.message_adapter(PingReply);
    ping_ref.tell(Ping { sender: reply_to });
    Behaviors::stopped()
  });

  let actor = kit.spawn(snitch);
  let term_probe = kit.create_test_probe::<()>();
  term_probe.expect_terminated(&actor);

  let ping = ping_probe.receive_message();
  ping.sender.tell(Pong("hi".to_owned()));
  assert_dead_letter_received(&dead_letter_probe, 1);
}

#[test]
fn message_adapters_must_stop_spawned_adapter_via_context_stop() {
  #[derive(Clone, Debug)]
  enum Cmd {
    Adapted(u32),
    StopAdapter(ActorRef<u32>),
    Ping,
  }

  let kit = ActorTestKit::new("MessageAdapterStopSpawnedSpec");
  let dead_letter_probe = kit.create_dead_letter_probe();
  let adapter_probe = kit.create_test_probe::<ActorRef<u32>>();
  let event_probe = kit.create_test_probe::<String>();
  let adapter_reply = adapter_probe.actor_ref().clone();
  let event_reply = event_probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Cmd>| {
    let adapter = context.spawn_message_adapter(Cmd::Adapted);
    adapter_reply.tell(adapter);
    let event_reply = event_reply.clone();
    Behaviors::receive(move |context, cmd| match cmd {
      | Cmd::Adapted(n) => {
        event_reply.tell(format!("adapted:{n}"));
        Behaviors::same()
      },
      | Cmd::StopAdapter(adapter) => {
        context.stop(&adapter);
        event_reply.tell("stopped".to_owned());
        Behaviors::same()
      },
      | Cmd::Ping => {
        event_reply.tell("pong".to_owned());
        Behaviors::same()
      },
    })
  }));

  let adapter = adapter_probe.receive_message();
  actor.tell(Cmd::StopAdapter(adapter.clone()));
  event_probe.expect_message("stopped".to_owned());

  adapter.tell(42);
  actor.tell(Cmd::Ping);
  event_probe.expect_message("pong".to_owned());
  assert_dead_letter_received(&dead_letter_probe, 1);
}

#[test]
fn message_adapters_must_stop_shared_adapter_via_context_stop() {
  #[derive(Clone, Debug)]
  enum Cmd {
    Adapted(u32),
    StopAdapter(ActorRef<u32>),
    Ping,
  }

  let kit = ActorTestKit::new("MessageAdapterStopSharedSpec");
  let dead_letter_probe = kit.create_dead_letter_probe();
  let adapter_probe = kit.create_test_probe::<ActorRef<u32>>();
  let event_probe = kit.create_test_probe::<String>();
  let adapter_reply = adapter_probe.actor_ref().clone();
  let event_reply = event_probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Cmd>| {
    let adapter = context.message_adapter(Cmd::Adapted);
    adapter_reply.tell(adapter);
    let event_reply = event_reply.clone();
    Behaviors::receive(move |context, cmd| match cmd {
      | Cmd::Adapted(n) => {
        event_reply.tell(format!("adapted:{n}"));
        Behaviors::same()
      },
      | Cmd::StopAdapter(adapter) => {
        context.stop(&adapter);
        event_reply.tell("stopped".to_owned());
        Behaviors::same()
      },
      | Cmd::Ping => {
        event_reply.tell("pong".to_owned());
        Behaviors::same()
      },
    })
  }));

  let adapter = adapter_probe.receive_message();
  actor.tell(Cmd::StopAdapter(adapter.clone()));
  event_probe.expect_message("stopped".to_owned());

  adapter.tell(99);
  actor.tell(Cmd::Ping);
  event_probe.expect_message("pong".to_owned());
  assert_dead_letter_received(&dead_letter_probe, 1);
}
