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

//! A message that the kernel holds while the code of the user fails or a copy of it goes on (#4178).
//!
//! In Pekko the exception of a resizer, of a routing logic or of a log handler leaves `sendMessage`, and
//! the garbage collector gets the message (`routing/RoutedActorCell.scala:145-150`,
//! `routing/Resizer.scala:302-309`, `routing/Router.scala:128-132`, `actor/dungeon/Dispatch.scala:136-179`).
//! Here the message goes while that failure unwinds, and its drop may panic too. A second panic ends the
//! process, so every test runs in a child process of this binary.

use std::{
  env,
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::{MessageQueue, MessageQueueFactory, UnboundedQueue},
  event::EventClass,
  message::Message,
  routing::{
    router_config::{PoolKind, RouterConfig},
    selection::SelectedRoutee,
    Resizer, Routee, Router, RoutingLogic,
  },
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_port::sync::LockFactory;

const IN_CHILD: &str = "FRAKTOR_UNSENT_MESSAGE_DROP_CHILD";
const MAILBOX: &str = "sends-to-its-actor";

/// What the system logs for a message that nobody has taken.
const UNTAKEN: &str = "swallowing the panic of a value that was dropped because nobody has taken it";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    // A backtrace for each panic would take most of the time.
    .env("RUST_BACKTRACE", "0")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

static BRITTLE_DROPS: AtomicUsize = AtomicUsize::new(0);

/// A message whose drop panics when it is brittle.
#[derive(Debug, Eq, PartialEq)]
struct Request {
  is_brittle: bool,
}

const BRITTLE: Request = Request { is_brittle: true };

impl Drop for Request {
  fn drop(&mut self) {
    if self.is_brittle {
      BRITTLE_DROPS.fetch_add(1, Ordering::SeqCst);
      panic!("the drop of a message panics (expected)");
    }
  }
}

/// Hands every message to the test.
struct Worker(mpsc::Sender<Message>);

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.send(message).expect("the test listens");
    Ok(())
  }
}

fn system(setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup("UnsentMessages", Arc::new(ChannelBoundary::new()), setup)
}

fn logged_by(system: &ActorSystem) -> mpsc::Receiver<String> {
  let (sender, logged) = mpsc::channel();
  let listener = system.downgrade().function_ref("errors", move |_, message| {
    let error = message.downcast_ref::<Error>().expect("an error");
    sender.send(error.message().unwrap_or_default().to_string()).unwrap_or_default();
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  logged
}

fn panic_of(call: impl FnOnce()) -> String {
  let payload = panic::catch_unwind(AssertUnwindSafe(call)).expect_err("the call fails");
  match payload.downcast::<&'static str>() {
    | Ok(text) => text.to_string(),
    | Err(payload) => *payload.downcast::<String>().expect("a text"),
  }
}

/// Cannot tell the time once a message comes.
struct FailingResizer;

impl Resizer for FailingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    assert!(message_counter == 0, "the resizer fails (expected)");
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

#[test]
fn the_failure_of_a_resizer_reaches_the_sender_of_a_message_whose_drop_panics() {
  in_a_child_process("the_failure_of_a_resizer_reaches_the_sender_of_a_message_whose_drop_panics", || {
    let mut system = system(ActorSystemSetup::empty());
    let logged = logged_by(&system);
    let (sender, _received) = mpsc::channel();
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(FailingResizer);
    let router = system.actor_of(Props::new(move || Worker(sender.clone())).with_router(pool));
    system.run_until_idle();
    assert_eq!(panic_of(|| router.tell(BRITTLE, router.no_sender())), "the resizer fails (expected)");
    assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
    assert_eq!(logged.try_iter().collect::<Vec<_>>(), [UNTAKEN]);
  });
}

struct FailingLogic;

impl RoutingLogic for FailingLogic {
  fn select<'a>(&self, _message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    panic!("the logic fails (expected)")
  }
}

#[test]
fn the_failure_of_a_routing_logic_reaches_the_sender_of_a_message_whose_drop_panics() {
  in_a_child_process("the_failure_of_a_routing_logic_reaches_the_sender_of_a_message_whose_drop_panics", || {
    let system = system(ActorSystemSetup::empty());
    let logged = logged_by(&system);
    let router = Router::new(Arc::new(FailingLogic), Vec::new());
    let dead_letters = system.dead_letters();
    let route = || router.route(Message::new(BRITTLE), dead_letters.no_sender(), &dead_letters);
    assert_eq!(panic_of(route), "the logic fails (expected)");
    assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
    assert_eq!(logged.try_iter().collect::<Vec<_>>(), [UNTAKEN]);
  });
}

/// Reads every message back as one that is not brittle.
struct Reader;

impl Serializer for Reader {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9003)
  }

  fn class_name(&self) -> &str {
    "app.Reader"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(Request { is_brittle: false }))
  }
}

#[test]
fn a_message_that_was_read_back_arrives_when_the_drop_of_the_sent_one_panics() {
  in_a_child_process("a_message_that_was_read_back_arrives_when_the_drop_of_the_sent_one_panics", || {
    let serialization = SerializationSetup::new(|cx| {
      let bound = cx.types().register::<Request>("app.Request");
      vec![SerializerDetails::new("app", Arc::new(Reader), vec![bound])]
    });
    let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
    let mut system = system(ActorSystemSetup::empty().with_setup(settings).with_setup(serialization));
    let (sender, received) = mpsc::channel();
    let worker = system.actor_of(Props::new(move || Worker(sender.clone())));
    system.run_until_idle();
    let logged = logged_by(&system);
    worker.tell(BRITTLE, worker.no_sender());
    system.run_until_idle();
    assert_eq!(logged.try_iter().collect::<Vec<_>>(), [UNTAKEN]);
    let received = received.try_recv().expect("the copy arrives");
    assert_eq!(received.downcast_ref::<Request>(), Some(&Request { is_brittle: false }));
  });
}

/// Starts a child on the queue of the test. Only the queue of a child is made after its reference, without
/// a place that keeps what it is sent.
struct Parent;

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (sender, _received) = mpsc::channel();
    context.actor_of(Props::new(move || Worker(sender.clone())).with_mailbox(MAILBOX), "child").expect("a free name");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Sends a message to the actor whose queue it makes, and keeps the panic of that send.
struct SendingFactory(Arc<Mutex<Option<String>>>);

impl MessageQueueFactory for SendingFactory {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    if let Some(owner) = owner {
      *self.0.lock().unwrap() = Some(panic_of(|| owner.tell(BRITTLE, owner.no_sender())));
    }
    Arc::new(UnboundedQueue::new(locks))
  }
}

#[test]
fn the_failure_of_a_log_handler_reaches_the_sender_to_an_actor_without_a_queue() {
  in_a_child_process("the_failure_of_a_log_handler_reaches_the_sender_to_an_actor_without_a_queue", || {
    let thrown = Arc::default();
    let factory = Arc::new(SendingFactory(Arc::clone(&thrown)));
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
    let mut system = system(ActorSystemSetup::empty().with_setup(settings));
    let listener = system.downgrade().function_ref("errors", |_, _| panic!("the log handler fails (expected)"));
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    system.actor_of(Props::new(|| Parent));
    system.run_until_idle();
    assert_eq!(thrown.lock().unwrap().as_deref(), Some("the log handler fails (expected)"));
    assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
  });
}
