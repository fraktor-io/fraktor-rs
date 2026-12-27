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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// actor-tests/src/test/scala/org/apache/pekko/event/LoggingReceiveSpec.scala

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  ActorLogClass, Debug, Error, Info, LogEvent, LogLevel, LogPublisher, LoggingReceive, Mdc, MdcValue,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::DiagnosticActorLogging;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Receive;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::event::EventLogLevel;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TIMEOUT: Duration = Duration::from_secs(3);

struct TestLogActor;

impl Actor for TestLogActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(5)))
      .with_decider(|_, _| Directive::Restart)
  }
}

fn lifecycle_system() -> ActorSystem {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  ActorSystem::with_setup("lifecycle", Arc::new(ChannelBoundary::new()), setup)
}

/// Receives events until each of `expected` matched indexes has been seen,
/// skipping the events no matcher takes (Pekko's `expectMsgAllPF`).
fn expect_all_matching(probe: &mut TestProbe, expected: usize, pick: impl Fn(&Message) -> Option<usize>) {
  let mut seen = vec![false; expected];
  while seen.contains(&false) {
    let index = probe.fish_for_specific_message(TIMEOUT, &pick);
    seen[index] = true;
  }
}

fn debug_of<'a>(message: &'a Message, source: &str, class: Option<ActorLogClass>) -> Option<&'a Debug> {
  message
    .downcast_ref::<Debug>()
    .filter(|event| event.log_source() == source && (class.is_none() || event.actor_log_class() == class))
}

#[test]
fn an_actor_must_log_supervision_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let supervisor = TestActorRef::new(&mut system, || TestLogActor).actor_ref();
  let lname = supervisor.path().parent().to_string();
  let sname = supervisor.path().to_string();

  probe.fish_for_specific_message(TIMEOUT, |message| {
    debug_of(message, &lname, None)
      .filter(|event| event.message().is_some_and(|text| text.starts_with("now supervising")))
      .map(|_| ())
  });

  TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor, "none").unwrap();

  probe.fish_for_specific_message(TIMEOUT, |message| {
    debug_of(message, &sname, None)
      .filter(|event| event.message().is_some_and(|text| text.starts_with("now supervising")))
      .map(|_| ())
  });
}

#[test]
fn an_actor_must_log_life_cycle_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Error>()));
  let class = Some(ActorLogClass::of::<TestLogActor>());
  let started = started_prefix(class);

  let supervisor = TestActorRef::new(&mut system, || TestLogActor).actor_ref();
  let sname = supervisor.path().to_string();
  expect_all_matching(&mut probe, 2, |message| {
    let event = message.downcast_ref::<Debug>()?;
    if event.log_source() == sname
      && event.actor_log_class() == class
      && event.message().is_some_and(|text| text.starts_with("started"))
    {
      Some(0)
    } else if event.message().is_some_and(|text| text.starts_with("now supervising")) {
      Some(1)
    } else {
      None
    }
  });

  let actor =
    TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor, "none").unwrap().actor_ref();
  let aname = actor.path().to_string();
  let supervising = format!("now supervising TestActor[{aname}]");
  expect_all_matching(&mut probe, 2, |message| {
    if debug_of(message, &aname, class)
      .is_some_and(|event| event.message().is_some_and(|text| text.starts_with(&started)))
    {
      Some(0)
    } else if debug_of(message, &sname, class).is_some_and(|event| event.message() == Some(supervising.as_str())) {
      Some(1)
    } else {
      None
    }
  });

  let killed = Arc::new(AtomicUsize::new(0));
  let counter = system.function_ref("countKilled", {
    let killed = Arc::clone(&killed);
    move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Error>().is_some_and(|event| event.cause_name() == Some("ActorKilledException")) {
        killed.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(counter), EventClass::of::<Error>()));
  actor.tell(Kill, probe.ref_handle());
  expect_all_matching(&mut probe, 3, |message| {
    if message.downcast_ref::<Error>().is_some_and(|event| {
      event.log_source() == aname
        && event.cause_name() == Some("ActorKilledException")
        && event.message() == Some("Kill")
    }) {
      Some(0)
    } else if debug_of(message, &aname, class).is_some_and(|event| event.message() == Some("restarting")) {
      Some(1)
    } else if debug_of(message, &aname, class).is_some_and(|event| event.message() == Some("restarted")) {
      Some(2)
    } else {
      None
    }
  });

  system.run_until_idle();
  assert_eq!(killed.load(Ordering::SeqCst), 1, "Kill logs its ActorKilledException once");

  system.stop(&supervisor);
  expect_all_matching(&mut probe, 3, |message| {
    if debug_of(message, &aname, class).is_some_and(|event| event.message() == Some("stopped")) {
      Some(0)
    } else if debug_of(message, &sname, class).is_some_and(|event| event.message() == Some("stopping")) {
      Some(1)
    } else if debug_of(message, &sname, class).is_some_and(|event| event.message() == Some("stopped")) {
      Some(2)
    } else {
      None
    }
  });
}

fn started_prefix(class: Option<ActorLogClass>) -> String {
  format!("started ({}", class.expect("the test actor has a log class").type_name())
}

#[test]
fn an_actor_must_log_death_watch_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let supervisor = TestActorRef::new(&mut system, || TestLogActor);
  let child = TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor.actor_ref(), "none")
    .unwrap()
    .actor_ref();
  let path = child.path().to_string();

  supervisor.watch(&child);
  let watched = probe.fish_for_specific_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Debug>()
      .filter(|event| {
        event.log_source() == path && event.message().is_some_and(|text| text.starts_with("now watched by"))
      })
      .cloned()
  });
  assert_eq!(watched.actor_log_class(), Some(ActorLogClass::of::<TestLogActor>()));

  supervisor.unwatch(&child);
  let unwatched = probe.fish_for_specific_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Debug>()
      .filter(|event| {
        event.log_source() == path && event.message().is_some_and(|text| text.starts_with("no longer watched by"))
      })
      .cloned()
  });
  assert_eq!(unwatched.actor_log_class(), Some(ActorLogClass::of::<TestLogActor>()));
}

/// Starts a system on the calling thread with `settings` and the event
/// stream's log level at debug (`pekko.loglevel = DEBUG`).
fn debug_system(name: &str, settings: DebugSettings) -> ActorSystem {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  system.event_stream().set_log_level(LogLevel::Debug);
  system
}

fn receive_logging_system() -> ActorSystem {
  debug_system("logging", DebugSettings::defaults().with_receive(true))
}

fn debug_probe(system: &mut ActorSystem) -> TestProbe {
  let probe = TestProbe::new(system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  probe
}

struct LoggedActor(Box<dyn Receive>);

impl Actor for LoggedActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.receive(context, message);
    Ok(())
  }
}

struct ReceiveUnit;

impl Receive for ReceiveUnit {
  fn is_defined_at(&self, _: &ActorContext<'_>, message: &Message) -> bool {
    message.is::<()>()
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct Reply;

impl Receive for Reply {
  fn is_defined_at(&self, _: &ActorContext<'_>, _: &Message) -> bool {
    true
  }

  fn apply(&mut self, context: &mut ActorContext<'_>, _: Message) {
    context.tell(&context.sender(), "x");
  }
}

#[test]
fn logging_receive_must_decorate_a_receive() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<UnhandledMessage>()));
  let actor = system.actor_of(Props::new(|| {
    LoggedActor(Box::new(LoggingReceive::new(Some("funky".to_owned()), Box::new(ReceiveUnit))))
  }));
  let sender = system.dead_letters();
  let expected = format!("received unhandled message hallo from {sender}");
  actor.tell("hallo", sender);
  let event = probe.expect_msg_type::<Debug>();
  assert_eq!(
    (event.log_source(), event.log_class(), event.actor_log_class(), event.message()),
    ("funky", 0, None, Some(expected.as_str()))
  );
  probe.expect_msg_type::<UnhandledMessage>();
}

struct SwitchingActor(Box<dyn Receive>);

impl Actor for SwitchingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"becomenull") {
      let mut switched = ReceiveUnit;
      context.push_behavior(move |context, message| {
        switched.receive(context, message);
        Ok(())
      });
    } else {
      self.0.receive(context, message);
    };
    Ok(())
  }
}

fn expect_handled_reply(probe: &mut TestProbe, actor: &TestActorRef, class: ActorLogClass) {
  let event = probe.expect_msg_type::<Debug>();
  let expected = format!("received handled message buh from {}", probe.ref_handle());
  assert_eq!(event.log_source(), actor.actor_ref().path().to_string());
  assert_eq!(event.actor_log_class(), Some(class));
  assert_eq!(event.message(), Some(expected.as_str()));
  probe.expect_msg(&"x");
}

#[test]
fn logging_receive_must_be_added_on_actor_if_requested() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<UnhandledMessage>()));
  let actor = TestActorRef::from_props(
    &mut system,
    Props::with_context(|context| SwitchingActor(LoggingReceive::apply(context, Box::new(Reply)))),
  );
  actor.tell("buh", probe.ref_handle());
  expect_handled_reply(&mut probe, &actor, ActorLogClass::of::<SwitchingActor>());

  actor.tell("becomenull", probe.ref_handle());
  actor.tell("bah", probe.ref_handle());
  let unhandled = probe.expect_msg_type::<UnhandledMessage>();
  assert_eq!(unhandled.message().downcast_ref::<&str>(), Some(&"bah"));
  assert_eq!(unhandled.recipient(), &actor.actor_ref());
}

#[test]
fn logging_receive_must_not_duplicate_logging() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  let actor = TestActorRef::from_props(
    &mut system,
    Props::with_context(|context| {
      let logged = LoggingReceive::apply(context, Box::new(Reply));
      LoggedActor(LoggingReceive::apply(context, logged))
    }),
  );
  actor.tell("buh", probe.ref_handle());
  expect_handled_reply(&mut probe, &actor, ActorLogClass::of::<LoggedActor>());
}

struct Hello;

impl Receive for Hello {
  fn is_defined_at(&self, _: &ActorContext<'_>, message: &Message) -> bool {
    message.downcast_ref::<&str>() == Some(&"hello")
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct DiagnosticReceive {
  log: LogPublisher,
  receive: Option<Box<dyn Receive>>,
}

impl Actor for DiagnosticReceive {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.receive = Some(LoggingReceive::apply(context, Box::new(Hello)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.receive.as_mut().unwrap().receive(context, message);
    Ok(())
  }
}

impl DiagnosticActorLogging for DiagnosticReceive {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }

  fn mdc(&mut self, _: &Message) -> Mdc {
    Mdc::from([("hello".to_owned(), MdcValue::from("mdc"))])
  }
}

#[test]
fn logging_receive_must_log_with_mdc() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  let actor = system.actor_of(Props::diagnostic(|log| DiagnosticReceive { log, receive: None }));
  actor.tell("hello", system.dead_letters());
  let expected = Mdc::from([("hello".to_owned(), MdcValue::from("mdc"))]);
  probe
    .fish_for_message(TIMEOUT, |message| message.downcast_ref::<Debug>().is_some_and(|event| event.mdc() == &expected));
}

#[test]
fn logging_receive_must_support_various_log_level() {
  let mut system = receive_logging_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Info>()));
  let actor = TestActorRef::from_props(
    &mut system,
    Props::with_context(|context| {
      LoggedActor(LoggingReceive::apply_with_level(context, EventLogLevel::Info, Box::new(Reply)))
    }),
  );
  actor.tell("buh", probe.ref_handle());
  let expected = format!("received handled message buh from {}", probe.ref_handle());
  let source = actor.actor_ref().path().to_string();
  probe.fish_for_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Info>()
      .is_some_and(|event| event.log_source() == source && event.message() == Some(expected.as_str()))
  });
  probe.expect_msg(&"x");
}

#[test]
fn an_actor_must_log_auto_receive_messages_if_requested() {
  let mut system = debug_system("autoreceive", DebugSettings::defaults().with_autoreceive(true));
  let mut probe = debug_probe(&mut system);
  let actor = TestActorRef::new(&mut system, || TestLogActor);
  let path = actor.actor_ref().path().to_string();
  actor.tell(PoisonPill, system.dead_letters());
  probe.fish_for_message(TIMEOUT, |message| {
    message.downcast_ref::<Debug>().is_some_and(|event| {
      event.log_source() == path
        && event.message().is_some_and(|text| text.starts_with("received AutoReceiveMessage Envelope(PoisonPill"))
    })
  });
  system.run_until_idle();
  assert!(actor.is_terminated());
}
