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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala`.
//!
//! Covers all 8 upstream cases (5 `context.ask` cases from #1942 and 3
//! `context.askWithStatus` cases from #1981).

use std::{error::Error, fmt, panic::panic_any, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{actor::supervision::FailureDescriptions, pattern::ErrorMessage};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behaviors, Signal},
  context::ActorContext,
  pattern::StatusReply,
  props::Props,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestKitSettings};

use crate::support::{dispatchers, executors, setup, thread_name};

/// The pinned dispatchers of the spec's config (ActorContextAskSpec.scala:34-45).
const PING_PONG_DISPATCHER: &str = "ping-pong-dispatcher";
const SNITCH_DISPATCHER: &str = "snitch-dispatcher";

/// The test kit with the config of the spec.
fn spec_test_kit() -> ActorTestKit {
  let dispatchers =
    dispatchers().with_pinned(PING_PONG_DISPATCHER, executors()).with_pinned(SNITCH_DISPATCHER, executors());
  let descriptions = FailureDescriptions::empty().with::<NotImplementedError>();
  ActorTestKit::with_setup("ActorContextAskSpec", setup(dispatchers).with_setup(descriptions))
}

/// Scala's `NotImplementedError`.
#[derive(Debug)]
struct NotImplementedError(String);

impl fmt::Display for NotImplementedError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

// The Scala DSL ActorContext must "provide a safe ask" (ActorContextAskSpec.scala:54-85).
#[test]
fn actor_context_ask_must_provide_a_safe_ask() {
  #[derive(Clone, Debug)]
  struct Ping {
    sender: ActorRef<Pong>,
  }

  #[derive(Clone, Debug)]
  struct Pong {
    self_name: String,
    thread_name: String,
  }

  let kit = spec_test_kit();
  let ping_pong = kit.spawn_named_with_props(
    Behaviors::receive(|context, message: Ping| {
      message.sender.tell(Pong { self_name: context.self_ref().path().name().to_owned(), thread_name: thread_name() });
      Behaviors::same()
    }),
    "ping-pong",
    Props::empty().with_dispatcher_from_config(PING_PONG_DISPATCHER),
  );

  let probe = kit.create_test_probe::<Pong>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<Pong>| {
    let self_name = context.self_ref().path().name().to_owned();
    context.ask(
      &ping_pong,
      TestKitSettings::new().dilated(Duration::from_secs(3)),
      |reply_to| Ping { sender: reply_to },
      move |res: Result<Pong, Arc<dyn Error + Send + Sync>>| match res {
        | Ok(_) => Pong { self_name: format!("{self_name}1"), thread_name: thread_name() },
        | Err(ex) => panic!("unexpected ask failure: {ex}"),
      },
    );

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |pong| {
      reply_probe.tell(pong);
      Behaviors::same()
    })
  });

  kit.spawn_named_with_props(snitch, "snitch", Props::empty().with_dispatcher_from_config(SNITCH_DISPATCHER));

  let pong = probe.receive_message();
  assert_eq!(pong.self_name, "snitch1");
  assert!(pong.thread_name.starts_with("ActorContextAskSpec-snitch-dispatcher"), "{}", pong.thread_name);
}

// The Scala DSL ActorContext must "fail actor when mapping does not match response"
// (ActorContextAskSpec.scala:87-126).
#[test]
fn actor_context_ask_must_fail_actor_when_mapping_does_not_match_response() {
  #[derive(Clone, Debug)]
  struct Ping {
    respond_to: ActorRef<Pong>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong;

  let kit = spec_test_kit();
  let ping_pong = kit.spawn(Behaviors::receive_message(|ping: Ping| {
    ping.respond_to.tell(Pong);
    Behaviors::same()
  }));

  let probe = kit.create_test_probe::<String>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    context.ask(
      &ping_pong,
      TestKitSettings::new().dilated(Duration::from_secs(3)),
      |reply_to| Ping { respond_to: reply_to },
      |res: Result<Pong, Arc<dyn Error + Send + Sync>>| match res {
        | Ok(message) => panic_any(NotImplementedError(format!("{message:?}"))),
        | Err(ex) => ex.to_string(),
      },
    );

    let msg_probe = reply_probe.clone();
    let sig_probe = reply_probe.clone();
    Behaviors::receive_with_signal(
      move |_context, message| {
        msg_probe.tell(message);
        Behaviors::same()
      },
      move |_context, signal| {
        if matches!(signal, Signal::PostStop) {
          sig_probe.tell("stopped".to_owned());
          Behaviors::same()
        } else {
          Behaviors::unhandled()
        }
      },
    )
  });

  let actor = LoggingTestKit::error_cause::<NotImplementedError>()
    .with_message_contains("Pong")
    .expect(kit.system(), || kit.spawn(snitch));

  probe.expect_message("stopped".to_owned());
  probe.expect_terminated(&actor);
}

// The Scala DSL ActorContext must "deal with timeouts in ask" (ActorContextAskSpec.scala:128-146).
#[test]
fn actor_context_ask_must_deal_with_timeouts_in_ask() {
  let kit = ActorTestKit::new("ActorContextAskSpec");
  let dead_letters = kit.system().dead_letters::<String>();
  let probe = kit.create_test_probe::<String>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    context.ask(
      &dead_letters,
      Duration::from_millis(10),
      |_reply_to: ActorRef<String>| "boo".to_owned(),
      |res: Result<String, Arc<dyn Error + Send + Sync>>| match res {
        | Ok(m) => m,
        | Err(ex) => ex.to_string(),
      },
    );

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |message| {
      reply_probe.tell(message);
      Behaviors::same()
    })
  });

  kit.spawn(snitch);

  let msg = probe.receive_message();
  assert!(msg.contains("had already been terminated"), "unexpected timeout message: {msg}");
}

// The Scala DSL ActorContext must "must timeout if recipient doesn't reply in time"
// (ActorContextAskSpec.scala:148-170). Upstream asks with 10 ms. The timer starts
// before the question is made and named (AskPattern.scala:161, 178-183), so an
// asker that loses its processor for that long gets the type `unknown` (#3284).
// The longer timeout leaves it time to name the question.
#[test]
fn actor_context_ask_must_timeout_if_recipient_does_not_reply_in_time() {
  let kit = ActorTestKit::new("ActorContextAskSpec");
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(200));
  let target = kit.spawn(Behaviors::ignore::<String>());
  let target_path = target.path().to_string();
  let probe = kit.create_test_probe::<String>();
  let reply_probe = probe.actor_ref().clone();

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    context.ask(
      &target,
      timeout,
      |_reply_to: ActorRef<String>| "bar".to_owned(),
      |res: Result<String, Arc<dyn Error + Send + Sync>>| match res {
        | Ok(m) => m,
        | Err(ex) => ex.to_string(),
      },
    );

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |message| {
      reply_probe.tell(message);
      Behaviors::same()
    })
  });

  kit.spawn(snitch);

  let msg = probe.receive_message();
  assert!(msg.starts_with("Ask timed out on"), "unexpected timeout message: {msg}");
  assert!(msg.contains(&target_path), "timeout message must include target path {target_path}: {msg}");
  assert!(msg.contains("[alloc::string::String]") || msg.contains("String"), "must include message type: {msg}");
  let millis = format!("[{} ms]", timeout.as_millis());
  assert!(msg.contains(&millis), "timeout message must include {millis}: {msg}");
}

// The Scala DSL ActorContext must "receive replies in same order as sent"
// (ActorContextAskSpec.scala:172-201).
#[test]
fn actor_context_ask_must_receive_replies_in_same_order_as_sent() {
  #[derive(Clone, Debug)]
  struct Ping {
    n: usize,
    reply_to: ActorRef<Pong>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong {
    n: usize,
  }

  const N: usize = 100;
  let kit = ActorTestKit::new("ActorContextAskSpec");
  let probe = kit.create_test_probe::<Pong>();
  let reply_probe = probe.actor_ref().clone();

  let ping_pong = kit.spawn(Behaviors::receive_message(|message: Ping| {
    message.reply_to.tell(Pong { n: message.n });
    Behaviors::same()
  }));

  let snitch = Behaviors::setup(move |context: &mut dyn ActorContext<Pong>| {
    for n in 1..=N {
      context.ask(
        &ping_pong,
        Duration::from_secs(3),
        move |reply_to| Ping { n, reply_to },
        |res: Result<Pong, Arc<dyn Error + Send + Sync>>| match res {
          | Ok(pong) => pong,
          | Err(ex) => panic!("unexpected ask failure: {ex}"),
        },
      );
    }

    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |pong| {
      reply_probe.tell(pong);
      Behaviors::same()
    })
  });

  kit.spawn(snitch);

  let received: Vec<usize> = (0..N).map(|_| probe.receive_message().n).collect();
  assert_eq!(received, (1..=N).collect::<Vec<_>>());
}

#[test]
fn actor_context_ask_must_reach_live_target_in_another_actor_system_and_fail_after_stop() {
  #[derive(Clone, Debug)]
  enum RemoteMsg {
    Ping(ActorRef<String>),
    Sync(ActorRef<()>),
    Stop,
  }

  #[derive(Clone, Debug)]
  enum CallerCmd {
    Ask,
    Sync(ActorRef<()>),
    Got(Result<String, String>),
  }

  let remote_kit = ActorTestKit::new("ActorContextAskRemoteTarget");
  let remote_target = remote_kit.spawn(Behaviors::receive_message(|msg: RemoteMsg| match msg {
    | RemoteMsg::Ping(reply_to) => {
      reply_to.tell("remote-ok".to_owned());
      Behaviors::same()
    },
    | RemoteMsg::Sync(reply_to) => {
      reply_to.tell(());
      Behaviors::same()
    },
    | RemoteMsg::Stop => Behaviors::stopped(),
  }));

  let local_kit = ActorTestKit::new("ActorContextAskLocalCaller");
  let result_probe = local_kit.create_test_probe::<Result<String, String>>();
  let local_sync = local_kit.create_test_probe::<()>();
  let remote_sync = remote_kit.create_test_probe::<()>();
  let reply_probe = result_probe.actor_ref().clone();
  let target = remote_target.clone();

  let caller = local_kit.spawn(Behaviors::receive(move |context: &mut dyn ActorContext<CallerCmd>, cmd| match cmd {
    | CallerCmd::Ask => {
      context.ask(
        &target,
        Duration::from_secs(3),
        RemoteMsg::Ping,
        |res: Result<String, Arc<dyn Error + Send + Sync>>| CallerCmd::Got(res.map_err(|ex| ex.to_string())),
      );
      Behaviors::same()
    },
    | CallerCmd::Sync(reply_to) => {
      reply_to.tell(());
      Behaviors::same()
    },
    | CallerCmd::Got(outcome) => {
      reply_probe.tell(outcome);
      Behaviors::same()
    },
  }));

  caller.tell(CallerCmd::Ask);
  caller.tell(CallerCmd::Sync(local_sync.actor_ref().clone()));
  local_sync.expect_message(());
  remote_target.tell(RemoteMsg::Sync(remote_sync.actor_ref().clone()));
  remote_sync.expect_message(());
  assert_eq!(result_probe.receive_message(), Ok("remote-ok".to_owned()));

  let stop_probe = remote_kit.create_test_probe::<()>();
  remote_target.tell(RemoteMsg::Stop);
  stop_probe.expect_terminated(&remote_target);

  caller.tell(CallerCmd::Ask);
  let err = result_probe.receive_message().expect_err("ask to stopped remote actor must fail immediately");
  assert!(err.contains("had already been terminated"), "unexpected failure message: {err}");
}

// The Scala DSL ActorContext must "unwrap successful StatusReply messages using askWithStatus"
// (ActorContextAskSpec.scala:203-224).
#[test]
fn actor_context_ask_must_unwrap_successful_status_reply_messages_using_ask_with_status() {
  #[derive(Clone, Debug)]
  struct Ping {
    reply_to: ActorRef<StatusReply<Pong>>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong;

  #[derive(Clone, Debug)]
  enum ProbeMsg {
    Ping(Ping),
    Text(String),
  }

  let kit = ActorTestKit::new("ActorContextAskSpec");
  let probe = kit.create_test_probe::<ProbeMsg>();
  let probe_ref = probe.actor_ref().clone();

  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Pong>| {
    ctx.ask_with_status(
      &probe_ref,
      TestKitSettings::new().dilated(Duration::from_secs(3)),
      |reply_to| ProbeMsg::Ping(Ping { reply_to }),
      |res: Result<Pong, Arc<dyn Error + Send + Sync>>| match res {
        | Ok(Pong) => Pong,
        | Err(ex) => panic!("unexpected ask_with_status error: {ex}"),
      },
    );

    let reply_probe = probe_ref.clone();
    Behaviors::receive_message(move |Pong| {
      reply_probe.tell(ProbeMsg::Text("got pong".to_owned()));
      Behaviors::same()
    })
  }));

  let reply_to = match probe.receive_message() {
    | ProbeMsg::Ping(ping) => ping.reply_to,
    | other => panic!("expected Ping, got {other:?}"),
  };
  reply_to.tell(StatusReply::success(Pong));
  match probe.receive_message() {
    | ProbeMsg::Text(text) => assert_eq!(text, "got pong"),
    | other => panic!("expected Text(\"got pong\"), got {other:?}"),
  }
}

// The Scala DSL ActorContext must "unwrap error message StatusReply messages using askWithStatus"
// (ActorContextAskSpec.scala:226-247).
#[test]
fn actor_context_ask_must_unwrap_error_message_status_reply_messages_using_ask_with_status() {
  #[derive(Clone, Debug)]
  struct Ping {
    reply_to: ActorRef<StatusReply<Pong>>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong;

  #[derive(Clone, Debug)]
  enum ProbeMsg {
    Ping(Ping),
    ErrorReport { is_error_message: bool, message: String },
  }

  let kit = ActorTestKit::new("ActorContextAskSpec");
  let probe = kit.create_test_probe::<ProbeMsg>();
  let probe_ref = probe.actor_ref().clone();

  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Arc<dyn Error + Send + Sync>>| {
    ctx.ask_with_status(
      &probe_ref,
      TestKitSettings::new().dilated(Duration::from_secs(3)),
      |reply_to| ProbeMsg::Ping(Ping { reply_to }),
      |res: Result<Pong, Arc<dyn Error + Send + Sync>>| match res {
        | Err(ex) => ex,
        | Ok(wat) => panic!("Unexpected response {wat:?}"),
      },
    );

    let reply_probe = probe_ref.clone();
    Behaviors::receive_message(move |ex: Arc<dyn Error + Send + Sync>| {
      reply_probe.tell(ProbeMsg::ErrorReport {
        is_error_message: ex.downcast_ref::<ErrorMessage>().is_some(),
        message: ex.to_string(),
      });
      Behaviors::same()
    })
  }));

  let reply_to = match probe.receive_message() {
    | ProbeMsg::Ping(ping) => ping.reply_to,
    | other => panic!("expected Ping, got {other:?}"),
  };
  reply_to.tell(StatusReply::error_message("boho"));
  match probe.receive_message() {
    | ProbeMsg::ErrorReport { is_error_message, message } => {
      assert!(is_error_message, "expected ErrorMessage error type");
      assert_eq!(message, "boho");
    },
    | other => panic!("expected ErrorReport, got {other:?}"),
  }
}

// The Scala DSL ActorContext must "unwrap error with custom exception StatusReply messages using askWithStatus"
// (ActorContextAskSpec.scala:249-274).
#[test]
fn actor_context_ask_must_unwrap_error_with_custom_exception_status_reply_messages_using_ask_with_status() {
  #[derive(Clone, Debug)]
  struct Ping {
    reply_to: ActorRef<StatusReply<Pong>>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  struct Pong;

  #[derive(Debug, PartialEq, Eq)]
  struct TestError(&'static str);

  impl fmt::Display for TestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
      formatter.write_str(self.0)
    }
  }

  impl Error for TestError {}

  #[derive(Clone, Debug)]
  enum ProbeMsg {
    Ping(Ping),
    ErrorReport { is_test_error: bool, message: String },
  }

  let kit = ActorTestKit::new("ActorContextAskSpec");
  let probe = kit.create_test_probe::<ProbeMsg>();
  let probe_ref = probe.actor_ref().clone();

  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Arc<dyn Error + Send + Sync>>| {
    ctx.ask_with_status(
      &probe_ref,
      TestKitSettings::new().dilated(Duration::from_secs(3)),
      |reply_to| ProbeMsg::Ping(Ping { reply_to }),
      |res: Result<Pong, Arc<dyn Error + Send + Sync>>| match res {
        | Err(ex) => ex,
        | Ok(wat) => panic!("Unexpected response {wat:?}"),
      },
    );

    let reply_probe = probe_ref.clone();
    Behaviors::receive_message(move |ex: Arc<dyn Error + Send + Sync>| {
      reply_probe.tell(ProbeMsg::ErrorReport {
        is_test_error: ex.downcast_ref::<TestError>().is_some(),
        message: ex.to_string(),
      });
      Behaviors::same()
    })
  }));

  let reply_to = match probe.receive_message() {
    | ProbeMsg::Ping(ping) => ping.reply_to,
    | other => panic!("expected Ping, got {other:?}"),
  };
  reply_to.tell(StatusReply::error(TestError("boho")));
  match probe.receive_message() {
    | ProbeMsg::ErrorReport { is_test_error, message } => {
      assert!(is_test_error, "expected TestError error type");
      assert_eq!(message, "boho");
    },
    | other => panic!("expected ErrorReport, got {other:?}"),
  }
}

#[test]
fn actor_context_ask_zero_timeout_sends_once_and_maps_only_failure() {
  let mut kit = ActorTestKit::new("ContextZero");
  let mut remote = ActorTestKit::new("ContextTarget");
  let plain = remote.create_test_probe::<ActorRef<u32>>();
  let status = remote.create_test_probe::<ActorRef<StatusReply<u32>>>();
  let outcomes = kit.create_test_probe::<String>();
  let plain_ref = plain.actor_ref().clone();
  let status_ref = status.actor_ref().clone();
  let report = outcomes.actor_ref().clone();
  let stopped = kit.system().dead_letters::<ActorRef<u32>>();
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.ask(&plain_ref, Duration::ZERO, |reply| reply, |result| format!("plain {result:?}"));
    ctx.ask_with_status(&status_ref, Duration::ZERO, |reply| reply, |result| format!("status {result:?}"));
    ctx.ask(&stopped, Duration::ZERO, |reply| reply, |result| format!("stopped {result:?}"));
    let report = report.clone();
    Behaviors::receive_message(move |event| {
      report.tell(event);
      Behaviors::same()
    })
  }));
  for (api, reason) in
    [("plain", "must be positive"), ("status", "must be positive"), ("stopped", "already been terminated")]
  {
    let event = outcomes.receive_message();
    assert!(event.starts_with(api) && event.contains(reason), "{event}");
  }
  let reply = plain.receive_message();
  assert_eq!(reply, remote.system().dead_letters::<u32>());
  reply.tell(42);
  let reply = status.receive_message();
  assert_eq!(reply, remote.system().dead_letters::<StatusReply<u32>>());
  reply.tell(StatusReply::success(42));
  plain.expect_no_message();
  status.expect_no_message();
  outcomes.expect_no_message();
  kit.shutdown_test_kit();
  remote.shutdown_test_kit();
}
