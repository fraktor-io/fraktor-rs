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

//! Verifies that replies to `ActorContext::ask`, `ask_with_status`,
//! `message_adapter`, and `spawn_message_adapter` arrive identically whether
//! sent through the original `ActorRef`, a reference resolved from its
//! serialization format via `ActorRefResolver`, or one rebuilt via
//! `classic_ref().to_typed()` (#2736).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::InlineTaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    Status, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  adapter::classic::ClassicActorRefOps,
  behavior::{Behaviors, Signal},
  pattern::StatusReply,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Copy)]
enum RefRoute {
  AsGiven,
  ResolvedFromText,
  ViaClassicToTyped,
}

impl RefRoute {
  const ALL: [Self; 3] = [Self::AsGiven, Self::ResolvedFromText, Self::ViaClassicToTyped];

  fn reroute<M: Send + Sync + 'static>(self, resolver: &ActorRefResolver, original: ActorRef<M>) -> ActorRef<M> {
    match self {
      | Self::AsGiven => original,
      | Self::ResolvedFromText => {
        let serialized = resolver.to_serialization_format(&original);
        resolver.resolve_actor_ref::<M>(&serialized)
      },
      | Self::ViaClassicToTyped => original.classic_ref().expect("kernel reference").to_typed::<M>(),
    }
  }
}

#[derive(Clone)]
struct AskReq {
  reply_to: ActorRef<u32>,
}

#[derive(Clone)]
struct StatusAskReq {
  reply_to: ActorRef<StatusReply<u32>>,
}

#[test]
fn context_ask_receives_reply_through_all_reference_routes() {
  let mut kit = ActorTestKit::new("ResolvedAskReply");
  let resolver = ActorRefResolver::get(kit.system());
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for route in RefRoute::ALL {
    let resolver_for_responder = resolver.clone();
    let responder = kit.spawn(Behaviors::receive_message(move |req: AskReq| {
      let target = route.reroute(&resolver_for_responder, req.reply_to);
      target.tell(7_u32);
      Behaviors::same()
    }));

    let probe = kit.create_test_probe::<String>();
    let probe_ref = probe.actor_ref().clone();
    let _asker = kit.spawn(Behaviors::setup(move |ctx| {
      ctx.ask(
        &responder,
        timeout,
        |reply_to| AskReq { reply_to },
        |res| match res {
          | Ok(v) => format!("reply {v}"),
          | Err(err) => format!("failed: {err}"),
        },
      );
      let reply_probe = probe_ref.clone();
      Behaviors::receive_message(move |msg: String| {
        reply_probe.tell(msg);
        Behaviors::stopped()
      })
    }));

    assert_eq!(probe.receive_message(), "reply 7");
  }

  kit.shutdown_test_kit();
}

#[test]
fn context_ask_with_status_receives_reply_through_all_reference_routes() {
  let mut kit = ActorTestKit::new("ResolvedAskWithStatusReply");
  let resolver = ActorRefResolver::get(kit.system());
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for route in RefRoute::ALL {
    let resolver_for_responder = resolver.clone();
    let responder = kit.spawn(Behaviors::receive_message(move |req: StatusAskReq| {
      let target = route.reroute(&resolver_for_responder, req.reply_to);
      target.tell(StatusReply::success(9_u32));
      Behaviors::same()
    }));

    let probe = kit.create_test_probe::<String>();
    let probe_ref = probe.actor_ref().clone();
    let _asker = kit.spawn(Behaviors::setup(move |ctx| {
      ctx.ask_with_status(
        &responder,
        timeout,
        |reply_to| StatusAskReq { reply_to },
        |res| match res {
          | Ok(v) => format!("status {v}"),
          | Err(err) => format!("failed: {err}"),
        },
      );
      let reply_probe = probe_ref.clone();
      Behaviors::receive_message(move |msg: String| {
        reply_probe.tell(msg);
        Behaviors::stopped()
      })
    }));

    assert_eq!(probe.receive_message(), "status 9");
  }

  kit.shutdown_test_kit();
}

#[test]
fn message_adapter_receives_messages_through_all_reference_routes() {
  let mut kit = ActorTestKit::new("ResolvedMessageAdapter");
  let resolver = ActorRefResolver::get(kit.system());

  let ref_probe = kit.create_test_probe::<ActorRef<u32>>();
  let ref_probe_ref = ref_probe.actor_ref().clone();
  let out_probe = kit.create_test_probe::<String>();
  let out_probe_ref = out_probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup(move |ctx| {
    let adapter = ctx.message_adapter(|n: u32| format!("adapted {n}"));
    ref_probe_ref.tell(adapter);
    let out = out_probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      out.tell(msg);
      Behaviors::same()
    })
  }));

  let adapter_ref = ref_probe.receive_message();
  for (idx, route) in RefRoute::ALL.into_iter().enumerate() {
    let target = route.reroute(&resolver, adapter_ref.clone());
    let value = u32::try_from(idx + 1).expect("index fits u32");
    target.tell(value);
    assert_eq!(out_probe.receive_message(), format!("adapted {value}"));
  }

  kit.shutdown_test_kit();
}

#[test]
fn spawn_message_adapter_receives_messages_through_all_reference_routes() {
  let mut kit = ActorTestKit::new("ResolvedSpawnMessageAdapter");
  let resolver = ActorRefResolver::get(kit.system());

  let ref_probe = kit.create_test_probe::<ActorRef<u32>>();
  let ref_probe_ref = ref_probe.actor_ref().clone();
  let out_probe = kit.create_test_probe::<String>();
  let out_probe_ref = out_probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup(move |ctx| {
    let adapter = ctx.spawn_message_adapter(|n: u32| format!("spawned {n}"));
    ref_probe_ref.tell(adapter);
    let out = out_probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      out.tell(msg);
      Behaviors::same()
    })
  }));

  let adapter_ref = ref_probe.receive_message();
  for (idx, route) in RefRoute::ALL.into_iter().enumerate() {
    let target = route.reroute(&resolver, adapter_ref.clone());
    let value = u32::try_from(idx + 10).expect("index fits u32");
    target.tell(value);
    assert_eq!(out_probe.receive_message(), format!("spawned {value}"));
  }

  kit.shutdown_test_kit();
}

#[test]
fn wrong_type_through_resolved_adapter_ref_matches_original_ref_behavior() {
  let mut kit = ActorTestKit::new("ResolvedAdapterWrongType");
  let resolver = ActorRefResolver::get(kit.system());

  // 1. Registered `message_adapter`: unregistered type becomes UnhandledMessage.
  let ref_probe = kit.create_test_probe::<ActorRef<u32>>();
  let ref_probe_ref = ref_probe.actor_ref().clone();
  let _actor = kit.spawn(Behaviors::setup(move |ctx| {
    let adapter = ctx.message_adapter(|n: u32| format!("adapted {n}"));
    ref_probe_ref.tell(adapter);
    Behaviors::ignore::<String>()
  }));
  let adapter_ref = ref_probe.receive_message();

  let unhandled_probe = kit.create_test_probe::<String>();
  let unhandled_ref = unhandled_probe.actor_ref().clone();
  let subscriber = kit.system().classic().downgrade().function_ref("unhandled-watch", move |_, msg| {
    if msg.downcast_ref::<UnhandledMessage>().is_some() {
      unhandled_ref.tell(String::from("unhandled"));
    }
  });
  assert!(kit
    .system()
    .classic()
    .event_stream()
    .subscribe(Some(subscriber.clone()), EventClass::of::<UnhandledMessage>()));

  let resolved_wrong = resolver.resolve_actor_ref::<String>(&resolver.to_serialization_format(&adapter_ref));
  resolved_wrong.tell(String::from("wrong-type"));
  assert_eq!(unhandled_probe.receive_message(), "unhandled");
  kit.system().classic().event_stream().unsubscribe_all(Some(subscriber));

  // 2. `spawn_message_adapter`: wrong type triggers MessageAdaptionFailure, same as original ref.
  let spawn_ref_probe = kit.create_test_probe::<ActorRef<u32>>();
  let spawn_ref_probe_ref = spawn_ref_probe.actor_ref().clone();
  let failure_probe = kit.create_test_probe::<String>();
  let failure_probe_ref = failure_probe.actor_ref().clone();
  let _spawn_actor = kit.spawn(Behaviors::setup(move |ctx| {
    let adapter = ctx.spawn_message_adapter(|n: u32| format!("spawned {n}"));
    spawn_ref_probe_ref.tell(adapter);
    let signal_ref = failure_probe_ref.clone();
    Behaviors::receive_signal(move |_, signal| {
      if matches!(signal, Signal::MessageAdaptionFailure(_)) {
        signal_ref.tell(String::from("adaption-failure"));
      }
      Behaviors::same::<String>()
    })
  }));
  let spawned_ref = spawn_ref_probe.receive_message();
  let resolved_spawned_wrong = resolver.resolve_actor_ref::<String>(&resolver.to_serialization_format(&spawned_ref));
  resolved_spawned_wrong.tell(String::from("wrong-type"));
  assert_eq!(failure_probe.receive_message(), "adaption-failure");

  kit.shutdown_test_kit();
}

#[test]
fn shared_status_success_reply_does_not_hang_asker() {
  let mut kit = ActorTestKit::new("SharedStatusSuccessReply");
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let kept: Arc<Mutex<Vec<Status>>> = Arc::new(Mutex::new(Vec::new()));
  let kept_for_responder = Arc::clone(&kept);

  let responder = kit.spawn(Behaviors::receive_message(move |req: AskReq| {
    let shared_status = Status::success(7_u32);
    kept_for_responder.lock().expect("kept lock").push(shared_status.clone());
    let classic = req.reply_to.classic_ref().expect("kernel reply ref");
    classic.tell(Message::new(shared_status), classic.no_sender());
    Behaviors::same()
  }));

  let result_probe = kit.create_test_probe::<String>();
  let result_probe_ref = result_probe.actor_ref().clone();
  let _asker = kit.spawn(Behaviors::setup(move |ctx| {
    ctx.ask(
      &responder,
      timeout,
      |reply_to| AskReq { reply_to },
      |res| match res {
        | Ok(v) => format!("reply {v}"),
        | Err(err) => format!("failed: {err}"),
      },
    );
    let result_ref = result_probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      result_ref.tell(msg);
      Behaviors::same()
    })
  }));

  let outcome = result_probe.receive_message();
  assert!(
    outcome.starts_with("failed: "),
    "externally shared reply must fail via Result without panicking, got {outcome}"
  );
  kit.shutdown_test_kit();
}

#[test]
fn raw_reply_and_status_success_succeed_on_inline_executor() {
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor)));
  let mut kit = ActorTestKit::with_setup("InlineRawAskReply", setup);
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  let raw_responder = kit.spawn(Behaviors::receive_message(|req: AskReq| {
    let classic = req.reply_to.classic_ref().expect("kernel reply ref");
    classic.tell(Message::new(42_u32), classic.no_sender());
    Behaviors::same()
  }));
  let status_responder = kit.spawn(Behaviors::receive_message(|req: AskReq| {
    let classic = req.reply_to.classic_ref().expect("kernel reply ref");
    classic.tell(Message::new(Status::success(99_u32)), classic.no_sender());
    Behaviors::same()
  }));

  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let _asker = kit.spawn(Behaviors::setup(move |ctx| {
    ctx.ask(
      &raw_responder,
      timeout,
      |reply_to| AskReq { reply_to },
      |res| match res {
        | Ok(v) => format!("raw:{v}"),
        | Err(err) => format!("raw-err:{err}"),
      },
    );
    ctx.ask(
      &status_responder,
      timeout,
      |reply_to| AskReq { reply_to },
      |res| match res {
        | Ok(v) => format!("status:{v}"),
        | Err(err) => format!("status-err:{err}"),
      },
    );
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      probe_ref.tell(msg);
      Behaviors::same()
    })
  }));

  let mut results = vec![probe.receive_message(), probe.receive_message()];
  results.sort();
  assert_eq!(results, vec!["raw:42", "status:99"]);
  kit.shutdown_test_kit();
}
