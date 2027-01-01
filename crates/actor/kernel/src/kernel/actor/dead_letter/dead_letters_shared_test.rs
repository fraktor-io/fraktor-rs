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

use std::sync::Mutex;
use std::vec::Vec;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::DeadLettersShared;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::Identify;
use crate::kernel::actor::Kill;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::mailbox::Refusal;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStreamBus;
use crate::kernel::event::EventStreamBusWeak;
use crate::kernel::executor::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::actor_path::RootActorPath;
#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_system::ActorSystem;
#[cfg(feature = "test-support")]
use crate::kernel::actor::logging::EventSink;
#[cfg(feature = "test-support")]
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::supervision::ActorError;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::DeadLetterKind;
use crate::kernel::actor::ActorContext;
/// The kind of a system message, without the handles inside it, so the
/// comparisons below do not need `SystemMessage: PartialEq` (which the enum
/// does not derive).
#[cfg(feature = "test-support")]
use core::any::Any;
use fraktor_actor_domain::actor::Address;
#[cfg(feature = "test-support")]
use std::sync::atomic::AtomicBool;
#[cfg(feature = "test-support")]
use std::sync::atomic::AtomicUsize;
#[cfg(feature = "test-support")]
use std::sync::atomic::Ordering;
#[derive(Clone, Debug, PartialEq, Eq)]
enum Kind {
  Create,
  Suspend,
  Resume,
  Recreate,
  Failed,
  Terminate,
  Supervise,
  Watch,
  Unwatch,
  DeathWatchNotification,
}

fn kind_of(message: &SystemMessage) -> Kind {
  match message {
    | SystemMessage::Create { .. } => Kind::Create,
    | SystemMessage::Suspend => Kind::Suspend,
    | SystemMessage::Resume { .. } => Kind::Resume,
    | SystemMessage::Recreate { .. } => Kind::Recreate,
    | SystemMessage::Failed { .. } => Kind::Failed,
    | SystemMessage::Terminate => Kind::Terminate,
    | SystemMessage::Supervise { .. } => Kind::Supervise,
    | SystemMessage::Watch { .. } => Kind::Watch,
    | SystemMessage::Unwatch { .. } => Kind::Unwatch,
    | SystemMessage::DeathWatchNotification { .. } => Kind::DeathWatchNotification,
  }
}

/// One report that reached dead letters, read back as what it carries.
#[derive(Clone, Debug, PartialEq)]
enum Routed {
  Dead(Kind, ActorRef, ActorRef),
  Suppressed(Kind, ActorRef, ActorRef),
}

fn read_report(message: &Message) -> Option<Routed> {
  if let Some(dead) = message.downcast_ref::<DeadLetter>() {
    return dead
      .message()
      .downcast_ref::<SystemMessage>()
      .map(|carried| Routed::Dead(kind_of(carried), dead.sender().clone(), dead.recipient().clone()));
  }
  if let Some(dead) = message.downcast_ref::<SuppressedDeadLetter>() {
    return dead
      .message()
      .downcast_ref::<SystemMessage>()
      .map(|carried| Routed::Suppressed(kind_of(carried), dead.sender().clone(), dead.recipient().clone()));
  }
  None
}

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn new_executor() -> Executor {
  let address = Address::new("pekko", "DeadLettersSharedTest");
  let root = RootActorPath::new(address);
  Executor::new(ActorPath::from_root(root), Arc::new(ChannelBoundary::new()))
}

/// Builds the shared state wired to a fresh bus, and subscribes a function
/// reference to `any()` that records each report as the system message it
/// carries. The bus is returned so the weak handle the shared state keeps can
/// upgrade for the life of the test.
fn shared_with_reports(executor: &mut Executor) -> (Arc<DeadLettersShared>, EventStreamBus, Arc<Mutex<Vec<Routed>>>) {
  let shared = Arc::new(DeadLettersShared::new(Arc::default()));
  let bus = EventStreamBus::new();
  shared.set_bus(bus.downgrade());
  let delivered: Arc<Mutex<Vec<Routed>>> = Arc::new(Mutex::new(Vec::new()));
  let inbox = delivered.clone();
  let collector =
    executor.function_ref("systemMessageSharedCollector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(report) = read_report(&message) {
        inbox.lock().unwrap().push(report);
      }
    });
  bus.subscribe(Some(collector), EventClass::any());
  (shared, bus, delivered)
}

// `Resume` for a closed mailbox is `DeadLetter(Resume, target, target)`.
#[test]
fn a_resume_is_a_dead_letter_naming_the_owner_on_both_ends() {
  let mut executor = new_executor();
  let (shared, _bus, reports) = shared_with_reports(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();

  shared.route_system_undeliverable(SystemMessage::Resume { cause: None }, target.clone(), &dead_letters);

  assert_eq!(
    *reports.lock().unwrap(),
    std::vec![Routed::Dead(Kind::Resume, target.clone(), target)],
    "a Resume is a DeadLetter whose sender and recipient are the closed mailbox's owner"
  );
}

// `Create` for a closed mailbox is `DeadLetter(Create, target, target)`.
#[test]
fn a_create_is_a_dead_letter_naming_the_owner_on_both_ends() {
  let mut executor = new_executor();
  let (shared, _bus, reports) = shared_with_reports(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();

  shared.route_system_undeliverable(SystemMessage::Create { failure: None }, target.clone(), &dead_letters);

  assert_eq!(
    *reports.lock().unwrap(),
    std::vec![Routed::Dead(Kind::Create, target.clone(), target)],
    "a Create is a DeadLetter whose sender and recipient are the closed mailbox's owner"
  );
}

// `Terminate` and `DeathWatchNotification` are suppressed, naming the dead
// letters handle as the reference that processed them.
#[test]
fn terminate_and_death_watch_notification_are_suppressed() {
  let mut executor = new_executor();
  let (shared, _bus, reports) = shared_with_reports(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let child = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();

  shared.route_system_undeliverable(SystemMessage::Terminate, target.clone(), &dead_letters);
  shared.route_system_undeliverable(
    SystemMessage::DeathWatchNotification { actor: child, existence_confirmed: true, address_terminated: false },
    target.clone(),
    &dead_letters,
  );

  assert_eq!(
    *reports.lock().unwrap(),
    std::vec![
      Routed::Suppressed(Kind::Terminate, target.clone(), dead_letters.clone()),
      Routed::Suppressed(Kind::DeathWatchNotification, target, dead_letters),
    ],
    "a Terminate and a DeathWatchNotification are suppressed, naming the dead letters handle"
  );
}

// A `Watch` told as a message tells its watcher that the actor is gone and an `Unwatch` is ignored; neither
// is published (`ActorRef.scala:656-671, 705-724`, `Mailboxes.scala:69-72`).
#[test]
fn a_watch_told_as_a_message_is_answered_on_every_route() {
  let mut executor = new_executor();
  let (shared, _bus, reports) = shared_with_reports(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let empty = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();
  let gone: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let inbox = gone.clone();
  let watcher = executor.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      inbox.lock().unwrap().push(terminated.target().clone());
    }
  });
  let watch = |watchee: &ActorRef, watcher: &ActorRef| {
    Message::new(SystemMessage::Watch { watchee: watchee.clone(), watcher: watcher.clone() })
  };
  let unwatch = Message::new(SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
  let nobody = || dead_letters.no_sender();
  let letter = |message| Message::new(DeadLetter::from_message(message, dead_letters.clone(), target.clone()));

  shared.route_undeliverable(watch(&target, &watcher), nobody(), target.clone(), Refusal::Closed, &dead_letters);
  shared.route_at_dead_letters(watch(&target, &watcher), nobody(), &dead_letters);
  shared.route_at_dead_letters(letter(watch(&target, &watcher)), nobody(), &dead_letters);
  shared.route_at_empty(watch(&empty, &watcher), nobody(), empty.clone(), &dead_letters);
  shared.route_at_empty(letter(watch(&empty, &watcher)), nobody(), empty.clone(), &dead_letters);
  let answered = [&target, &target, &target, &empty, &empty].map(Clone::clone);
  assert_eq!(*gone.lock().unwrap(), answered);

  shared.route_at_dead_letters(watch(&dead_letters, &watcher), nobody(), &dead_letters);
  shared.route_at_dead_letters(watch(&target, &dead_letters), nobody(), &dead_letters);
  shared.route_at_empty(watch(&target, &watcher), nobody(), empty.clone(), &dead_letters);
  shared.route_undeliverable(unwatch.clone(), nobody(), target.clone(), Refusal::Closed, &dead_letters);
  shared.route_at_dead_letters(unwatch.clone(), nobody(), &dead_letters);
  shared.route_at_empty(unwatch, nobody(), empty, &dead_letters);
  assert_eq!(gone.lock().unwrap().len(), answered.len(), "neither a watch of nobody nor an unwatch is answered");
  assert_eq!(*reports.lock().unwrap(), Vec::new());
}

// The kind of a system message that is told as a message decides on its suppression
// (`SystemMessage.scala:236, 247`).
#[test]
fn the_kind_of_a_system_message_told_as_a_message_decides_on_its_suppression() {
  let mut executor = new_executor();
  let (shared, _bus, reports) = shared_with_reports(&mut executor);
  let dead_letters = executor.dead_letters();
  for message in [SystemMessage::Terminate, SystemMessage::Suspend] {
    shared.route_at_dead_letters(Message::new(message), dead_letters.no_sender(), &dead_letters);
  }
  assert_eq!(
    *reports.lock().unwrap(),
    [
      Routed::Suppressed(Kind::Terminate, dead_letters.clone(), dead_letters.clone()),
      Routed::Dead(Kind::Suspend, dead_letters.clone(), dead_letters),
    ]
  );
}

type DeadLetterBuckets = (Arc<Mutex<Vec<DeadLetter>>>, Arc<Mutex<Vec<SuppressedDeadLetter>>>);

/// Builds the shared state wired to a fresh bus and records every published
/// `DeadLetter` and `SuppressedDeadLetter` separately.
fn shared_with_dead_letter_buckets(
  executor: &mut Executor,
) -> (Arc<DeadLettersShared>, EventStreamBus, DeadLetterBuckets) {
  let shared = Arc::new(DeadLettersShared::new(Arc::default()));
  let bus = EventStreamBus::new();
  shared.set_bus(bus.downgrade());
  let dead_letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let suppressed: Arc<Mutex<Vec<SuppressedDeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let dead_inbox = dead_letters.clone();
  let suppressed_inbox = suppressed.clone();
  let collector = executor.function_ref("deadLetterBucketCollector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(dead) = message.downcast_ref::<DeadLetter>() {
      dead_inbox.lock().unwrap().push(dead.clone());
    } else if let Some(event) = message.downcast_ref::<SuppressedDeadLetter>() {
      suppressed_inbox.lock().unwrap().push(event.clone());
    }
  });
  bus.subscribe(Some(collector), EventClass::any());
  (shared, bus, (dead_letters, suppressed))
}

#[test]
fn testkit_dead_letter_system_message_has_constructor_text() {
  let mut executor = new_executor();
  let (shared, _bus, (dead_events, _)) = shared_with_dead_letter_buckets(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();

  shared.route_system_undeliverable(SystemMessage::Create { failure: None }, target.clone(), &dead_letters);
  shared.route_system_undeliverable(SystemMessage::Suspend, target.clone(), &dead_letters);
  shared.route_system_undeliverable(SystemMessage::Resume { cause: None }, target, &dead_letters);

  let texts: Vec<_> = dead_events.lock().unwrap().iter().map(|dead| dead.message().display_text()).collect();
  assert_eq!(texts, ["Create(None)", "Suspend()", "Resume(null)"]);
}

// Pekko's `Kill` does not mix in `DeadLetterSuppression` (`Actor.scala:61`),
// so every dead letter routing path publishes it as `DeadLetter`.
#[test]
fn kill_is_not_suppressed_and_routes_as_dead_letter() {
  let mut executor = new_executor();
  let (shared, _bus, (dead_events, suppressed_events)) = shared_with_dead_letter_buckets(&mut executor);
  let sender = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let empty = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();

  assert!(!shared.is_suppressed(&Message::new(Kill)), "Kill must not be classified as suppressed");

  shared.route_undeliverable(Message::new(Kill), sender.clone(), target.clone(), Refusal::Closed, &dead_letters);
  shared.route_at_dead_letters(Message::new(Kill), sender.clone(), &dead_letters);
  shared.route_at_dead_letters(
    Message::new(DeadLetter::new(Kill, sender.clone(), target.clone())),
    sender.clone(),
    &dead_letters,
  );
  shared.route_unresolved(Message::new(Kill), sender.clone(), empty.clone(), &dead_letters);

  assert!(suppressed_events.lock().unwrap().is_empty(), "Kill must never be published as SuppressedDeadLetter");

  let recorded = dead_events.lock().unwrap();
  assert_eq!(recorded.len(), 4, "all four Kill routing paths must publish DeadLetter");
  let expected_recipients = [&target, &dead_letters, &target, &empty];
  for (event, expected_recipient) in recorded.iter().zip(expected_recipients) {
    assert_eq!(event.message().downcast_ref::<Kill>(), Some(&Kill), "the payload must be Kill");
    assert_eq!(event.sender(), &sender, "the sender must be preserved");
    assert_eq!(event.recipient(), expected_recipient, "the recipient must match the routing rule");
  }
}

// A subscriber of Pekko is told the event itself (`event/EventStream.scala:51-54`), so what was made
// from a dead letter goes where the dead letter goes: nowhere from a mailbox
// (`dispatch/Mailboxes.scala:69-72`) or an empty reference (`ActorRef.scala:656-662`), and back to
// the stream from the dead letters themselves (`ActorRef.scala:705-714`).
#[test]
fn a_message_made_from_a_dead_letter_takes_the_route_of_the_dead_letter() {
  let mut executor = new_executor();
  let (shared, _bus, (dead_events, suppressed_events)) = shared_with_dead_letter_buckets(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();
  let nobody = dead_letters.no_sender();
  let letter = Message::new(DeadLetter::new("undelivered", nobody.clone(), nobody.clone()));
  let made = |event: &Message| Message::new("made from it").made_from(event.dead_letter_event());

  shared.route_undeliverable(made(&letter), nobody.clone(), target.clone(), Refusal::Closed, &dead_letters);
  shared.route_at_empty(made(&letter), nobody.clone(), target.clone(), &dead_letters);
  assert!(dead_events.lock().unwrap().is_empty(), "no dead letter follows on a dead letter");

  // A full mailbox does not look at what it refuses (`dispatch/Mailbox.scala:436-450`).
  shared.route_undeliverable(made(&letter), nobody.clone(), target.clone(), Refusal::Full, &dead_letters);
  let refused = dead_events.lock().unwrap().pop().expect("the dead letter is the message of another one");
  let inner = refused.message().downcast_ref::<DeadLetter>().expect("the dead letter that the message was made from");
  assert_eq!(inner.message().downcast_ref::<&str>(), Some(&"undelivered"));
  assert_eq!(refused.recipient(), &target);

  shared.route_at_dead_letters(made(&letter), nobody.clone(), &dead_letters);
  let suppressed = Message::new(SuppressedDeadLetter::new("undelivered", nobody.clone(), nobody.clone()));
  shared.route_undeliverable(made(&suppressed), nobody, target.clone(), Refusal::Closed, &dead_letters);

  let recorded = dead_events.lock().unwrap();
  assert_eq!(recorded.len(), 2);
  assert_eq!(recorded[0].message().downcast_ref::<&str>(), Some(&"undelivered"));
  assert!(recorded[1].message().is::<SuppressedDeadLetter>(), "a suppressed one is wrapped once");
  assert_eq!(recorded[1].recipient(), &target);
  assert!(suppressed_events.lock().unwrap().is_empty());
}

// `PoisonPill` and `Terminated` remain suppressed (`Actor.scala:47`, `:125`).
#[test]
fn poison_pill_and_terminated_remain_suppressed() {
  let mut executor = new_executor();
  let (shared, _bus, (dead_events, suppressed_events)) = shared_with_dead_letter_buckets(&mut executor);
  let sender = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();
  let terminated = Terminated::new(target.clone(), true, false);

  assert!(shared.is_suppressed(&Message::new(PoisonPill)), "PoisonPill must remain suppressed");
  assert!(shared.is_suppressed(&Message::new(terminated.clone())), "Terminated must remain suppressed");

  shared.route_undeliverable(Message::new(PoisonPill), sender.clone(), target.clone(), Refusal::Closed, &dead_letters);
  shared.route_undeliverable(Message::new(terminated.clone()), sender.clone(), target, Refusal::Closed, &dead_letters);

  assert!(dead_events.lock().unwrap().is_empty(), "suppressed payloads must not publish DeadLetter");

  let recorded = suppressed_events.lock().unwrap();
  assert_eq!(recorded.len(), 2, "PoisonPill and Terminated must each publish SuppressedDeadLetter");
  assert_eq!(recorded[0].message().downcast_ref::<PoisonPill>(), Some(&PoisonPill));
  assert_eq!(recorded[0].sender(), &sender);
  assert_eq!(recorded[0].recipient(), &dead_letters);
  assert_eq!(recorded[1].message().downcast_ref::<Terminated>(), Some(&terminated));
  assert_eq!(recorded[1].sender(), &sender);
  assert_eq!(recorded[1].recipient(), &dead_letters);
}

// Pekko's `Identify` does not mix in `DeadLetterSuppression` (`Actor.scala:82`),
// and dead-letter / empty-ref special handling (`ActorRef.scala:672-674`, `:710-711`)
// replies `ActorIdentity(id, None)` from `dead_letters` without publishing `DeadLetter`
// or `SuppressedDeadLetter`.
#[test]
fn identify_is_not_suppressed_and_replies_none_across_dead_letter_routes() {
  let mut executor = new_executor();
  let (shared, _bus, (dead_events, suppressed_events)) = shared_with_dead_letter_buckets(&mut executor);
  let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let empty = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let dead_letters = executor.dead_letters();

  let replies: Arc<Mutex<Vec<(ActorRef, ActorIdentity)>>> = Arc::new(Mutex::new(Vec::new()));
  let replies_inbox = replies.clone();
  let sender =
    executor.function_ref("identifyReplyCollector", move |reply_sender: Option<&ActorRef>, message: Message| {
      if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
        replies_inbox
          .lock()
          .unwrap()
          .push((reply_sender.cloned().expect("an Identify reply carries its sender"), identity.clone()));
      }
    });

  assert!(!shared.is_suppressed(&Message::new(Identify::new(1_u64))), "Identify must not be classified as suppressed");

  shared.route_undeliverable(
    Message::new(Identify::new(10_u64)),
    sender.clone(),
    target.clone(),
    Refusal::Closed,
    &dead_letters,
  );
  shared.route_at_dead_letters(Message::new(Identify::new(20_u64)), sender.clone(), &dead_letters);
  shared.route_at_dead_letters(
    Message::new(DeadLetter::new(Identify::new(30_u64), sender.clone(), target)),
    dead_letters.clone(),
    &dead_letters,
  );
  shared.route_unresolved(Message::new(Identify::new(40_u64)), sender, empty, &dead_letters);

  assert!(dead_events.lock().unwrap().is_empty(), "Identify must not publish DeadLetter on special-handled routes");
  assert!(
    suppressed_events.lock().unwrap().is_empty(),
    "Identify must not publish SuppressedDeadLetter on special-handled routes"
  );

  let recorded = replies.lock().unwrap();
  assert_eq!(recorded.len(), 4, "all four Identify dead-letter routes must reply ActorIdentity(_, None)");
  let expected_ids = [10_u64, 20_u64, 30_u64, 40_u64];
  for ((reply_sender, identity), expected_id) in recorded.iter().zip(expected_ids) {
    assert_eq!(reply_sender, &dead_letters, "the reply sender must be dead_letters");
    assert_eq!(identity.correlation_id().downcast_ref::<u64>(), Some(&expected_id));
    assert_eq!(identity.actor_ref(), None, "dead-letter Identify reply must carry actor_ref = None");
  }
}

/// Counts the dead letters it is handed.
#[cfg(feature = "test-support")]
#[derive(Default)]
struct CountingSink {
  dead_letters: AtomicUsize,
}

#[cfg(feature = "test-support")]
impl EventSink for CountingSink {
  fn publish(&self, _event: &dyn LogEvent) {}

  fn publish_dead_letter(&self, _dead_letter: &DeadLetter, _kind: DeadLetterKind) {
    self.dead_letters.fetch_add(1, Ordering::SeqCst);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// An event sink whose drop routes a dead letter through the shared state
/// it was installed in, which takes the lock of the sink's slot again.
#[cfg(feature = "test-support")]
struct ReenteringSink {
  owner: Arc<DeadLettersShared>,
  dead_letters: ActorRef,
  dropped: Arc<AtomicBool>,
}

#[cfg(feature = "test-support")]
impl EventSink for ReenteringSink {
  fn publish(&self, _event: &dyn LogEvent) {}

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[cfg(feature = "test-support")]
impl Drop for ReenteringSink {
  fn drop(&mut self) {
    self.owner.route_at_dead_letters(Message::new("from drop"), self.dead_letters.clone(), &self.dead_letters);
    self.dropped.store(true, Ordering::SeqCst);
  }
}

// The replaced sink is dropped after the slot's lock is released, so a sink
// whose drop routes a dead letter reaches the new sink instead of spinning on
// the lock it is dropped under.
#[cfg(feature = "test-support")]
#[test]
fn replacing_the_event_sink_drops_the_old_one_outside_the_lock() {
  let mut executor = new_executor();
  let (shared, _bus, (dead_events, _suppressed_events)) = shared_with_dead_letter_buckets(&mut executor);
  let dead_letters = executor.dead_letters();
  let dropped = Arc::new(AtomicBool::new(false));
  shared.set_event_sink(Arc::new(ReenteringSink { owner: shared.clone(), dead_letters, dropped: dropped.clone() }));
  let replacement = Arc::new(CountingSink::default());

  shared.set_event_sink(replacement.clone());

  assert!(dropped.load(std::sync::atomic::Ordering::SeqCst), "the replacement drops the replaced sink");
  assert_eq!(
    replacement.dead_letters.load(std::sync::atomic::Ordering::SeqCst),
    1,
    "the dead letter routed from the drop reaches the new sink"
  );
  assert_eq!(dead_events.lock().unwrap().len(), 1, "the dead letter routed from the drop reaches the event stream");
}

// The executor, the shared state behind the dead letters handle, and the job
// that hands the sink a dead letter each hold the sink; dropping the system
// and every handle releases it.
#[cfg(feature = "test-support")]
#[test]
fn dropping_the_system_and_its_handles_releases_the_event_sink() {
  let system = ActorSystem::new("DeadLettersSinkLeakSpec", Arc::new(ChannelBoundary::new()));
  let sink = Arc::new(CountingSink::default());
  let weak = Arc::downgrade(&sink);
  system.set_event_sink(sink.clone());
  let dead_letters = system.dead_letters();

  dead_letters.tell("boom", dead_letters.clone());
  assert_eq!(sink.dead_letters.load(std::sync::atomic::Ordering::SeqCst), 1, "the sink is handed the dead letter");

  drop(system);
  drop(dead_letters);
  drop(sink);

  assert!(weak.upgrade().is_none(), "the event sink outlives the system and its handles");
}

// Keeps `EventStreamBusWeak` in use for the module above when it is compiled
// again (it is the weak handle type the shared state holds); remove this and
// the import once a test reads the handle directly.
#[allow(dead_code)]
fn _keep_imports(_: Option<EventStreamBusWeak>) {}
