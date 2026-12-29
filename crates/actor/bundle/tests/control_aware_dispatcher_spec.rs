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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/dispatch/ControlAwareDispatcherSpec.scala`.
//!
//! The two cases of the original, `:37-40` and `:42-45`, come first, each under
//! its name. The other tests cover the mailboxes that the port configures by
//! typed settings.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxRequirement, MailboxSemantics,
};
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::ControlMessage, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ImportantMessage;

impl ControlMessage for ImportantMessage {}

struct SelfSendingControlActor {
  sink: Arc<Mutex<Vec<String>>>,
}

impl Actor for SelfSendingControlActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = context.self_ref();
    me.tell("test", me.clone());
    me.tell("test2", me.clone());
    me.tell(ImportantMessage, me.clone());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ImportantMessage>() {
      self.sink.lock().unwrap().push(String::from("ImportantMessage"));
    } else if let Some(text) = message.downcast_ref::<&'static str>() {
      self.sink.lock().unwrap().push((*text).to_string());
    };
    Ok(())
  }
}

struct SpawningParent {
  dispatcher: &'static str,
  sink: Arc<Mutex<Vec<String>>>,
}

impl Actor for SpawningParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let sink = Arc::clone(&self.sink);
    let child_props =
      Props::new(move || SelfSendingControlActor { sink: Arc::clone(&sink) }).with_dispatcher(self.dispatcher);
    context.actor_of(child_props, "child").expect("configured control-aware dispatcher must succeed");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn run_control_aware_dispatcher_case(dispatcher_key: &'static str) {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("unbounded-control-dispatcher", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind("unbounded-control-dispatcher", MailboxKind::UnboundedControlAware)
    .define_dispatcher("bounded-control-dispatcher", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind("bounded-control-dispatcher", MailboxKind::BoundedControlAware);
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("ControlAwareDispatcherSpec", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<ImportantMessage>();

  let received = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&received);
  system.actor_of(Props::new(move || SpawningParent { dispatcher: dispatcher_key, sink: Arc::clone(&sink) }));
  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec!["ImportantMessage", "test", "test2"]);
}

// A ControlAwareDispatcher must: "deliver control messages first using an unbounded mailbox"
#[test]
fn unbounded_control_aware_dispatcher_delivers_control_messages_first() {
  run_control_aware_dispatcher_case("unbounded-control-dispatcher");
}

// A ControlAwareDispatcher must: "deliver control messages first using a bounded mailbox"
#[test]
fn bounded_control_aware_dispatcher_delivers_control_messages_first() {
  run_control_aware_dispatcher_case("bounded-control-dispatcher");
}

#[test]
fn default_mailbox_kind_follows_actor_configuration() {
  let default_mailbox = "pekko.actor.default-mailbox";
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("without-mailbox-kind", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, MailboxKind::Unbounded)
    .set_mailbox_kind(default_mailbox, MailboxKind::UnboundedControlAware);
  let mut aliased_settings = settings.clone();
  aliased_settings.alias_dispatcher("", DEFAULT_DISPATCHER_ID);

  let fifo = ["test", "test2", "ImportantMessage"];
  let control_first = ["ImportantMessage", "test", "test2"];
  for (settings, empty_dispatcher_order) in [(settings, control_first), (aliased_settings, fifo)] {
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(
      LoggersSetup::defaults()
        .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    );
    let mut system = ActorSystem::with_setup("DefaultMailboxKind", Arc::new(ChannelBoundary::new()), setup);
    system.register_control_message::<ImportantMessage>();

    for (dispatcher, mailbox, expected) in [
      (Some(DEFAULT_DISPATCHER_ID), Some(""), fifo),
      (Some(DEFAULT_DISPATCHER_ID), Some(default_mailbox), control_first),
      (None, Some("unbounded"), fifo),
      (Some(""), None, empty_dispatcher_order),
      (None, None, control_first),
      (Some("without-mailbox-kind"), None, control_first),
    ] {
      let received = Arc::new(Mutex::new(Vec::new()));
      let sink = Arc::clone(&received);
      let mut props = Props::new(move || SelfSendingControlActor { sink: Arc::clone(&sink) });
      if let Some(dispatcher) = dispatcher {
        props = props.with_dispatcher(dispatcher);
      }
      if let Some(mailbox) = mailbox {
        props = props.with_mailbox(mailbox);
      }
      system.actor_of(props);
      system.run_until_idle();
      assert_eq!(*received.lock().unwrap(), expected, "dispatcher {dispatcher:?}, mailbox {mailbox:?}");
    }
  }
}

#[test]
fn builtin_bounded_and_control_aware_mailboxes_enforce_capacity_and_priority() {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(
      "pekko.actor.mailbox.bounded-deque-based",
      MailboxDefinition::bounded(2, 2).with_push_timeout(PushTimeout::ZERO),
    )
    .define_mailbox(
      "pekko.actor.mailbox.bounded-control-aware-queue-based",
      MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO),
    );
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("BuiltinMailboxSemantics", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<ImportantMessage>();

  let dead_letters = Arc::new(Mutex::new(Vec::<String>::new()));
  let dl_sink = Arc::clone(&dead_letters);
  let listener = system.function_ref("dl-listener", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(dl) = message.downcast_ref::<DeadLetter>() {
      if let Some(text) = dl.message().downcast_ref::<&'static str>() {
        dl_sink.lock().unwrap().push((*text).to_string());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let deque_received = Arc::new(Mutex::new(Vec::<String>::new()));
  let deque_sink = Arc::clone(&deque_received);
  let deque_actor = system
    .actor_of_named(
      Props::new(move || SelfSendingControlActor { sink: Arc::clone(&deque_sink) })
        .with_mailbox("pekko.actor.mailbox.bounded-deque-based"),
      "bounded-deque",
    )
    .expect("bounded-deque-based must be accepted");
  // Queue 3 messages before running; capacity 2 drops the 3rd to dead letters.
  deque_actor.tell("m1", deque_actor.clone());
  deque_actor.tell("m2", deque_actor.clone());
  deque_actor.tell("m3", deque_actor.clone());
  system.run_until_idle();
  assert!(
    dead_letters.lock().unwrap().iter().any(|m| m == "m3"),
    "3rd message must overflow bounded-deque-based to dead letters: {:?}",
    *dead_letters.lock().unwrap()
  );

  let control_received = Arc::new(Mutex::new(Vec::<String>::new()));
  let control_sink = Arc::clone(&control_received);
  let control_actor = system
    .actor_of_named(
      Props::new(move || SelfSendingControlActor { sink: Arc::clone(&control_sink) })
        .with_mailbox("pekko.actor.mailbox.bounded-control-aware-queue-based"),
      "bounded-control",
    )
    .expect("bounded-control-aware-queue-based must be accepted");
  control_actor.tell("c1", control_actor.clone());
  control_actor.tell(ImportantMessage, control_actor.clone());
  control_actor.tell("overflow", control_actor.clone());
  system.run_until_idle();
  assert!(
    dead_letters.lock().unwrap().iter().any(|m| m == "overflow"),
    "3rd message must overflow bounded-control-aware-queue-based: {:?}",
    *dead_letters.lock().unwrap()
  );
  assert_eq!(control_received.lock().unwrap().first().map(String::as_str), Some("ImportantMessage"));
}

#[test]
fn builtin_mailbox_inherits_default_bound() {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(
      "pekko.actor.default-mailbox",
      MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO),
    )
    .set_mailbox_kind("pekko.actor.default-mailbox", MailboxKind::Unbounded)
    .define_dispatcher("smaller-dispatcher", MailboxDefinition::bounded(1, 0));
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("BuiltinMailboxCapacity", Arc::new(ChannelBoundary::new()), setup);
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&dead_letters);
  let listener = system.function_ref("overflow-listener", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(text) = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<&str>())
    {
      sink.lock().unwrap().push(*text);
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  for mailbox in ["pekko.actor.mailbox.bounded-deque-based", "pekko.actor.mailbox.bounded-control-aware-queue-based"] {
    let actor = system.actor_of(Props::empty().with_dispatcher("smaller-dispatcher").with_mailbox(mailbox));
    for message in ["first", "second", "third"] {
      actor.tell(message, actor.clone());
    }
    system.run_until_idle();
    assert_eq!(std::mem::take(&mut *dead_letters.lock().unwrap()), ["third"], "{mailbox}");
  }
}

#[test]
fn builtin_logger_queue_flushes_matching_log_events_on_stop_without_dead_letters() {
  struct Sink(Arc<Mutex<Vec<(LogLevel, String)>>>);

  impl EventSink for Sink {
    fn publish(&self, event: &dyn LogEvent) {
      self.0.lock().unwrap().push((event.level(), event.message().expect("the event carries a message").to_string()));
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
      self
    }
  }

  let mut system = ActorSystem::new("BuiltinLoggerQueue", Arc::new(ChannelBoundary::new()));
  let flushed = Arc::new(Mutex::new(Vec::new()));
  system.set_event_sink(Arc::new(Sink(Arc::clone(&flushed))));
  system.event_stream().set_log_level(LogLevel::Warning);

  let dead_letters = Arc::new(Mutex::new(0usize));
  let dl_count = Arc::clone(&dead_letters);
  let listener = system.function_ref("dl-count", move |_sender: Option<&ActorRef>, message: Message| {
    if message.is::<DeadLetter>() {
      *dl_count.lock().unwrap() += 1;
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let parent = system.actor_of(Props::empty());
  // `system.stop` on a top-level actor goes through `/user`'s `StopChild`
  // (`ActorSystem.scala:970-979`), so the logger queue would deliver its
  // messages before the stop. Spawn it under a top-level parent so the stop is
  // the direct `Terminate` of an inner actor (`:977`) and the queue's
  // `cleanUp` still runs with the messages queued.
  let logger = system
    .downgrade()
    .try_spawn_child(
      &parent,
      Props::empty().with_mailbox("pekko.actor.mailbox.logger-queue"),
      Some("logger"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("logger-queue must be accepted");
  system.run_until_idle();
  logger.tell(Error::new(String::from("src"), 0, "err"), logger.clone());
  logger.tell("non-log", logger.clone());
  logger.tell(Warning::new(String::from("src"), 0, "warn"), logger.clone());
  logger.tell(Info::new(String::from("src"), 0, "info"), logger.clone());
  logger.tell(Debug::new(String::from("src"), 0, "debug"), logger.clone());
  system.stop(&logger);
  system.run_until_idle();

  assert_eq!(
    *flushed.lock().unwrap(),
    vec![(LogLevel::Error, String::from("err")), (LogLevel::Warning, String::from("warn"))]
  );
  assert_eq!(*dead_letters.lock().unwrap(), 0, "logger-queue cleanUp must not route drained messages to dead letters");
}

#[test]
fn mailbox_kind_exposes_expected_semantics() {
  assert_eq!(MailboxKind::Unbounded.semantics(), MailboxSemantics::Unbounded);
  assert_eq!(MailboxKind::Bounded.semantics(), MailboxSemantics::Bounded);
  assert_eq!(MailboxKind::UnboundedDeque.semantics(), MailboxSemantics::UnboundedDeque);
  assert_eq!(MailboxKind::BoundedDeque.semantics(), MailboxSemantics::BoundedDeque);
  assert_eq!(MailboxKind::UnboundedControlAware.semantics(), MailboxSemantics::UnboundedControlAware);
  assert_eq!(MailboxKind::BoundedControlAware.semantics(), MailboxSemantics::BoundedControlAware);
  assert_eq!(MailboxKind::Logger.semantics(), MailboxSemantics::Logger);
}

#[test]
fn unbounded_mailbox_kind_with_finite_capacity_unstashes_without_dead_letters() {
  struct StashingActor {
    stashing: bool,
    delivered: Arc<Mutex<Vec<String>>>,
  }

  impl Actor for StashingActor {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let Some(text) = message.downcast_ref::<&'static str>() else {
        return Ok(());
      };
      if *text == "flush" {
        self.stashing = false;
        context.unstash_all();
      } else if self.stashing {
        context.stash()?;
      } else {
        self.delivered.lock().unwrap().push((*text).to_string());
      };
      Ok(())
    }
  }

  let mut settings = DispatchSettings::new();
  settings.define_mailbox("pekko.actor.mailbox.unbounded-deque-based", MailboxDefinition::bounded(1, 10));
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("UnboundedKindNormalizesCapacity", Arc::new(ChannelBoundary::new()), setup);

  let dead_letters = Arc::new(Mutex::new(Vec::<String>::new()));
  let dl_sink = Arc::clone(&dead_letters);
  let listener = system.function_ref("dl-listener", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(dl) = message.downcast_ref::<DeadLetter>() {
      if let Some(text) = dl.message().downcast_ref::<&'static str>() {
        dl_sink.lock().unwrap().push((*text).to_string());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let delivered = Arc::new(Mutex::new(Vec::<String>::new()));
  let sink = Arc::clone(&delivered);
  let actor = system
    .actor_of_named(
      Props::new(move || StashingActor { stashing: true, delivered: Arc::clone(&sink) })
        .with_mailbox("pekko.actor.mailbox.unbounded-deque-based"),
      "stashing",
    )
    .expect("unbounded-deque-based must be accepted");

  actor.tell("s1", actor.clone());
  actor.tell("s2", actor.clone());
  actor.tell("s3", actor.clone());
  actor.tell("flush", actor.clone());
  system.run_until_idle();

  assert_eq!(*delivered.lock().unwrap(), vec!["s1", "s2", "s3"]);
  assert!(dead_letters.lock().unwrap().is_empty(), "unbounded kind must not drop unstashed messages to dead letters");
}

#[test]
fn default_mailbox_with_bounded_definition_enforces_capacity_without_explicit_kind() {
  struct RecordingActor(Arc<Mutex<Vec<String>>>);

  impl Actor for RecordingActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        self.0.lock().unwrap().push((*text).to_string());
      };
      Ok(())
    }
  }

  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(
      "pekko.actor.default-mailbox",
      MailboxDefinition::bounded(2, 2).with_push_timeout(PushTimeout::ZERO),
    )
    .set_mailbox_kind("pekko.actor.default-mailbox", MailboxKind::Unbounded)
    .define_mailbox(
      "pekko.actor.mailbox.bounded-queue-based",
      MailboxDefinition::bounded(2, 2).with_push_timeout(PushTimeout::ZERO),
    )
    .set_dispatcher_mailbox_requirement(DEFAULT_DISPATCHER_ID, MailboxRequirement::Semantics(MailboxSemantics::Bounded))
    .set_dispatcher_mailbox_requirement(
      INTERNAL_DISPATCHER_ID,
      MailboxRequirement::Semantics(MailboxSemantics::Unbounded),
    );
  let setup = ActorSystemSetup::empty()
    .with_setup(settings)
    .with_setup(LoggersSetup::defaults().with_loggers_dispatcher(INTERNAL_DISPATCHER_ID));
  let mut system = ActorSystem::with_setup("DefaultMailboxBounded", Arc::new(ChannelBoundary::new()), setup);

  let dead_letters = Arc::new(Mutex::new(Vec::<String>::new()));
  let dl_sink = Arc::clone(&dead_letters);
  let listener = system.function_ref("dl-listener", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(dl) = message.downcast_ref::<DeadLetter>() {
      if let Some(text) = dl.message().downcast_ref::<&'static str>() {
        dl_sink.lock().unwrap().push((*text).to_string());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let received = Arc::new(Mutex::new(Vec::<String>::new()));
  let sink = Arc::clone(&received);
  let actor = system
    .actor_of_named(Props::new(move || RecordingActor(Arc::clone(&sink))), "bounded-default")
    .expect("bounded mailbox must be selected from dispatcher requirement");

  actor.tell("m1", actor.clone());
  actor.tell("m2", actor.clone());
  actor.tell("m3", actor.clone());
  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec!["m1", "m2"]);
  assert_eq!(*dead_letters.lock().unwrap(), vec!["m3"]);
}
