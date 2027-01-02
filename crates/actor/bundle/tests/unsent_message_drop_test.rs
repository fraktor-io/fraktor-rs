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
//!
//! The same goes for an interceptor of the dispatcher and for a priority function, which run before the
//! message is in the queue (`dispatch/Dispatcher.scala:80-84`, `dispatch/Mailbox.scala:756-798`), and for the
//! handler of the warning about a router that starts for too long (`actor/RepointableActorRef.scala:267-290`).

use std::{
  env,
  num::NonZeroUsize,
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::{CondvarQueueConditionFactory, CondvarSignalFactory},
  thread_pool::ThreadPoolExecutorFactory,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::UnstartedPushTimeout, ActorSystem, WeakActorSystem},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    logging::{Error, LogEvent, Warning},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    message_queue::{
      BoundedPriorityQueue, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue, UnboundedQueue,
    },
    DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID,
  },
  event::EventClass,
  message::Message,
  routing::{
    management::AddRoutee,
    router_config::{PoolKind, RouterConfig},
    selection::SelectedRoutee,
    tail_chopping::TailChoppingRoutingLogic,
    CustomRoutee, Resizer, Routee, Router, RoutingLogic,
  },
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// What an actor logs for a send that failed.
const FAILED_SEND: &str = "swallowing exception during message send";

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

/// A destination whose drop panics as the one of [`Request`] does.
struct BrittleRoutee;

impl CustomRoutee for BrittleRoutee {
  fn send(&self, _message: Message, _sender: ActorRef) {}
}

impl Drop for BrittleRoutee {
  fn drop(&mut self) {
    drop(BRITTLE);
  }
}

/// A message that a router gives to its head.
fn management() -> AddRoutee {
  AddRoutee::new(Routee::Custom(Arc::new(BrittleRoutee)))
}

const TARGET: &str = "target";

/// Code of the user that fails once the test has armed it.
#[derive(Clone, Default)]
struct Trap(Arc<AtomicBool>);

impl Trap {
  fn arm(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn spring(&self, text: &'static str) {
    if self.0.swap(false, Ordering::SeqCst) {
      panic::panic_any(text);
    }
  }
}

impl MessageDispatcherInterceptor for Trap {
  fn dispatch(&self, receiver: &ActorRef) {
    if receiver.path().name() == TARGET {
      self.spring("the interceptor fails (expected)");
    }
  }
}

/// Makes priority queues whose priority function fails.
struct Prioritized {
  trap: Trap,
  is_bounded: bool,
}

impl MessageQueueFactory for Prioritized {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let trap = self.trap.clone();
    let priority = move |_: &Message| {
      trap.spring("the priority function fails (expected)");
      MessagePriority::new(0)
    };
    if self.is_bounded {
      let (capacity, conditions) = (NonZeroUsize::new(8).expect("a capacity"), CondvarQueueConditionFactory);
      Arc::new(BoundedPriorityQueue::new(priority, capacity, Duration::ZERO, locks, &conditions))
    } else {
      Arc::new(PriorityQueue::new(priority, false, locks))
    }
  }
}

/// Runs `send` on a running actor that `props` describes, while the code of the user that `setup` puts in the
/// way of the message fails.
fn sends_past_a_trap(
  setup: impl FnOnce(Trap) -> ActorSystemSetup,
  props: impl FnOnce(Props) -> Props,
  send: fn(&ActorRef),
) {
  let trap = Trap::default();
  let mut system = system(setup(trap.clone()));
  let (sender, received) = mpsc::channel();
  let actor =
    system.try_actor_of(props(Props::new(move || Worker(sender.clone()))), Some(TARGET)).expect("a free name");
  let arrives = |system: &mut ActorSystem| {
    actor.tell(Request { is_brittle: false }, actor.no_sender());
    system.run_until_idle();
    received.recv_timeout(dilated(20_000)).expect("the message arrives");
  };
  arrives(&mut system);
  let logged = logged_by(&system);
  trap.arm();
  send(&actor);
  assert!(!trap.0.load(Ordering::SeqCst), "the code of the user has failed");
  assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
  assert_eq!(logged.try_iter().collect::<Vec<_>>(), [FAILED_SEND]);
  arrives(&mut system);
}

fn intercepted(trap: Trap) -> ActorSystemSetup {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5))
    .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(trap));
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory));
  ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers)
}

fn prioritized(trap: Trap, is_bounded: bool) -> ActorSystemSetup {
  let semantics = if is_bounded { MailboxSemantics::Bounded } else { MailboxSemantics::Unbounded };
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(MAILBOX, MailboxKind::Custom(Arc::new(Prioritized { trap, is_bounded }), semantics));
  ActorSystemSetup::empty().with_setup(settings)
}

fn pool_of(worker: Props) -> Props {
  worker.with_router(RouterConfig::new(PoolKind::RoundRobin, 1))
}

fn manage(router: &ActorRef) {
  router.tell(management(), router.no_sender());
}

fn tell_brittle(actor: &ActorRef) {
  actor.tell(BRITTLE, actor.no_sender());
}

#[test]
fn a_router_survives_a_failing_interceptor_and_the_drop_of_a_management_message() {
  in_a_child_process("a_router_survives_a_failing_interceptor_and_the_drop_of_a_management_message", || {
    sends_past_a_trap(intercepted, pool_of, manage);
  });
}

#[test]
fn an_actor_survives_a_failing_interceptor_and_the_drop_of_a_message() {
  in_a_child_process("an_actor_survives_a_failing_interceptor_and_the_drop_of_a_message", || {
    sends_past_a_trap(intercepted, |worker| worker, tell_brittle);
  });
}

#[test]
fn an_actor_survives_a_failing_priority_function_and_the_drop_of_a_message() {
  in_a_child_process("an_actor_survives_a_failing_priority_function_and_the_drop_of_a_message", || {
    let setup = |trap| prioritized(trap, false);
    sends_past_a_trap(setup, |worker| worker.with_mailbox(MAILBOX), tell_brittle);
  });
}

#[test]
fn an_actor_survives_a_failing_bounded_priority_function_and_the_drop_of_a_message() {
  in_a_child_process("an_actor_survives_a_failing_bounded_priority_function_and_the_drop_of_a_message", || {
    let setup = |trap| prioritized(trap, true);
    sends_past_a_trap(setup, |worker| worker.with_mailbox(MAILBOX), tell_brittle);
  });
}

/// Routes a brittle message to `routee`, which waits for `within` to answer `sender`.
fn chop(system: &ActorSystem, routee: ActorRef, within: Duration, sender: ActorRef) {
  let logic = TailChoppingRoutingLogic::new(within, dilated(20_000));
  let router = Router::new(Arc::new(logic), vec![Routee::ActorRef(routee)]);
  router.route(Message::new(BRITTLE), sender, &system.dead_letters());
}

#[test]
fn the_failure_of_the_sender_of_a_tail_chopped_message_reaches_the_caller() {
  in_a_child_process("the_failure_of_the_sender_of_a_tail_chopped_message_reaches_the_caller", || {
    let system = system(ActorSystemSetup::empty());
    let sender = system.downgrade().function_ref("sender", |_, _| panic!("the sender fails (expected)"));
    let routee = system.dead_letters();
    assert_eq!(panic_of(|| chop(&system, routee, Duration::ZERO, sender)), "the sender fails (expected)");
    assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
  });
}

#[test]
fn a_system_survives_a_failing_routee_and_the_drop_of_a_tail_chopped_message() {
  in_a_child_process("a_system_survives_a_failing_routee_and_the_drop_of_a_tail_chopped_message", || {
    let mut system = system(ActorSystemSetup::empty());
    let routee = system.downgrade().function_ref("routee", |_, _| panic!("the routee fails (expected)"));
    let logged = logged_by(&system);
    chop(&system, routee, dilated(20_000), system.dead_letters());
    system.run_until_idle();
    assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
    assert_eq!(logged.try_iter().collect::<Vec<_>>(), ["the routee fails (expected)"]);
  });
}

/// Keeps the sender of a message while the router hands on what it held, until the test lets it go on.
struct StoppingResizer {
  reached: Mutex<mpsc::Sender<()>>,
  released: Mutex<mpsc::Receiver<()>>,
}

impl Resizer for StoppingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    if message_counter == 1 {
      self.reached.lock().unwrap().send(()).expect("the other thread waits for the start");
      self.released.lock().unwrap().recv_timeout(dilated(20_000)).expect("the other thread gives up first");
    }
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

#[test]
fn the_failure_of_a_log_handler_reaches_a_sender_that_waited_too_long_for_a_router() {
  in_a_child_process("the_failure_of_a_log_handler_reaches_a_sender_that_waited_too_long_for_a_router", || {
    let (reached, at_the_resizer) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let resizer = StoppingResizer { reached: Mutex::new(reached), released: Mutex::new(released) };
    let mut system = system(ActorSystemSetup::empty().with_setup(UnstartedPushTimeout::new(dilated(40))));
    let listener = system.downgrade().function_ref("warnings", |_, message| {
      let warning = message.downcast_ref::<Warning>().and_then(LogEvent::message).unwrap_or_default();
      assert!(!warning.starts_with("dropping message"), "the log handler fails (expected)");
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>());
    let (sender, received) = mpsc::channel();
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
    let router = system.actor_of(Props::new(move || Worker(sender.clone())).with_router(pool));
    router.tell(Request { is_brittle: false }, router.no_sender());
    let late = thread::spawn(move || {
      at_the_resizer.recv_timeout(dilated(20_000)).expect("the router hands on the first message");
      let thrown = panic_of(|| router.tell(BRITTLE, router.no_sender()));
      release.send(()).expect("the start waits");
      thrown
    });
    system.run_until_idle();
    assert_eq!(late.join().expect("the sender goes on"), "the log handler fails (expected)");
    assert_eq!(BRITTLE_DROPS.load(Ordering::SeqCst), 1);
    assert_eq!(received.try_iter().count(), 1, "only the first message arrives");
  });
}
