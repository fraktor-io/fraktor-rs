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

use core::time::Duration;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent};
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
  Actor, ActorContext, PoisonPill, Props, Terminated,
};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
use std::sync::mpsc;
use std::thread;
fn stopped_echo(spec: &mut FraktorSpec) -> ActorRef {
  let actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&actor);
  actor.tell(PoisonPill, spec.test_actor());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &actor);
  actor
}

#[test]
fn system_stream_already_has_an_unsubscriber() {
  let mut spec = FraktorSpec::new("DoubleInit");
  let probe = TestProbe::new(spec.system_mut());
  assert!(!spec.system().event_stream().init_unsubscriber(probe.ref_handle()));
}

fn info_probe(spec: &mut FraktorSpec) -> TestProbe {
  let probe = TestProbe::new(spec.system_mut());
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Info>());
  probe
}

#[test]
fn default_listener_resolves_at_its_system_path() {
  let spec = FraktorSpec::new("DefaultListenerPath");
  let system = spec.system();
  let uri = "fraktor://DefaultListenerPath/system/deadLetterListener";
  let path = ActorPath::from_string(uri).unwrap();
  let listener = system.resolve_actor_ref(&path);
  assert_eq!(listener, system.resolve_actor_ref(&path), "the default listener is registered at {uri}");
  assert_eq!(listener.path().to_string(), uri);

  let legacy = ActorPath::from_string("fraktor://DefaultListenerPath/system/DeadLetterListener").unwrap();
  assert_ne!(system.resolve_actor_ref(&legacy), system.resolve_actor_ref(&legacy), "{legacy} must be unregistered");
}

const DEAD_LETTER_FOOTER: &str = "This logging can be turned off or adjusted with configuration settings \
  'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.";

fn parse_actor_uid(token: &str, expected_path: &ActorPath) -> i32 {
  let prefix = format!("Actor[{expected_path}#");
  let uid_text = token
    .strip_prefix(&prefix)
    .and_then(|rest| rest.strip_suffix(']'))
    .unwrap_or_else(|| panic!("expected Actor[{expected_path}#<non-zero i32>], got {token:?}"));
  let uid: i32 = uid_text.parse().unwrap_or_else(|err| panic!("expected signed 32-bit uid in {token:?}: {err}"));
  assert_ne!(uid, 0, "real actor must have a non-zero uid in {token:?}");
  uid
}

fn parse_dead_letter_parties<'a>(message: &'a str, type_name: &str, count: u32) -> (Option<&'a str>, &'a str) {
  let prefix = format!("Message [{type_name}] ");
  let rest = message.strip_prefix(&prefix).unwrap_or_else(|| panic!("unexpected dead letter prefix: {message:?}"));
  let (sender_token, rest) = if let Some(after_from) = rest.strip_prefix("from ") {
    let (sender_token, after_to) =
      after_from.split_once(" to ").unwrap_or_else(|| panic!("missing recipient separator: {message:?}"));
    (Some(sender_token), after_to)
  } else {
    let after_to = rest.strip_prefix("to ").unwrap_or_else(|| panic!("missing 'to ' clause: {message:?}"));
    (None, after_to)
  };
  let middle =
    format!(" was not delivered. [{count}] dead letters encountered. If this is not an expected behavior then ");
  let (recipient_token_1, rest) =
    rest.split_once(&middle).unwrap_or_else(|| panic!("missing delivery body: {message:?}"));
  let recipient_token_2 = rest
    .strip_suffix(&format!(" may have terminated unexpectedly. {DEAD_LETTER_FOOTER}"))
    .unwrap_or_else(|| panic!("unexpected dead letter suffix: {message:?}"));
  assert_eq!(recipient_token_1, recipient_token_2, "recipient token must match in both clauses: {message:?}");
  (sender_token, recipient_token_1)
}

#[test]
fn default_listener_publishes_the_dead_letter_text_and_recipient_source() {
  let mut spec = FraktorSpec::new("DefaultDeadLetter");
  let actor = stopped_echo(&mut spec);
  let mut probe = info_probe(&mut spec);
  let sender = spec.test_actor();
  actor.tell(1_i32, sender.clone());
  let info: Info = probe.expect_msg_type();
  let recipient = actor.path();
  assert_eq!(info.log_source(), recipient.to_string());
  let (sender_token, recipient_token) =
    parse_dead_letter_parties(info.message().expect("the event carries a message"), "i32", 1);
  let sender_token = sender_token.expect("real sender must appear in from clause");
  let sender_uid = parse_actor_uid(sender_token, &sender.path());
  let recipient_uid = parse_actor_uid(recipient_token, &recipient);
  assert_ne!(sender_uid, recipient_uid);
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}

#[test]
fn dead_letter_info_formats_function_ref_with_uid_and_undefined_uid_without_hash() {
  let mut spec = FraktorSpec::new("DeadLetterUidFormats");
  let dead_actor = stopped_echo(&mut spec);
  let mut probe = info_probe(&mut spec);

  // FunctionRef as sender -> stopped ordinary actor as recipient: both carry non-zero #uid.
  let fn_sender = spec.system_mut().function_ref("fnSender", |_: Option<&ActorRef>, _: Message| {});
  dead_actor.tell(1_i32, fn_sender.clone());
  let info: Info = probe.expect_msg_type();
  assert_eq!(info.log_source(), dead_actor.path().to_string());
  let (sender_token, recipient_token) =
    parse_dead_letter_parties(info.message().expect("the event carries a message"), "i32", 1);
  let sender_token = sender_token.expect("FunctionRef sender must appear in from clause");
  let fn_sender_uid = parse_actor_uid(sender_token, &fn_sender.path());
  let actor_uid = parse_actor_uid(recipient_token, &dead_actor.path());
  assert_ne!(fn_sender_uid, actor_uid);

  // Stopped FunctionRef as recipient with deadLetters sender: recipient carries non-zero #uid, no from clause.
  let fn_recipient = spec.system_mut().function_ref("fnRecipient", |_: Option<&ActorRef>, _: Message| {});
  spec.system_mut().stop(&fn_recipient);
  spec.system_mut().run_until_idle();
  let dead_letters = spec.system().dead_letters();
  fn_recipient.tell(2_i32, dead_letters.clone());
  let info: Info = probe.expect_msg_type();
  assert_eq!(info.log_source(), fn_recipient.path().to_string());
  let (sender_token, recipient_token) =
    parse_dead_letter_parties(info.message().expect("the event carries a message"), "i32", 2);
  assert_eq!(sender_token, None, "deadLetters sender must be omitted");
  parse_actor_uid(recipient_token, &fn_recipient.path());

  // deadLetters as recipient (uid == 0): formatted as Actor[path] without #uid.
  dead_letters.tell(3_i32, dead_letters.clone());
  let info: Info = probe.expect_msg_type();
  assert_eq!(info.log_source(), dead_letters.path().to_string());
  let (sender_token, recipient_token) =
    parse_dead_letter_parties(info.message().expect("the event carries a message"), "i32", 3);
  assert_eq!(sender_token, None, "deadLetters sender must be omitted");
  assert_eq!(recipient_token, format!("Actor[{}]", dead_letters.path()));

  // Unresolved resolve_actor_ref as recipient (uid == 0): formatted as Actor[path] without #uid.
  let missing_path = ActorPath::from_string("fraktor://DeadLetterUidFormats/user/missing").unwrap();
  let missing = spec.system().resolve_actor_ref(&missing_path);
  missing.tell(4_i32, dead_letters);
  let info: Info = probe.expect_msg_type();
  assert_eq!(info.log_source(), missing_path.to_string());
  let (sender_token, recipient_token) =
    parse_dead_letter_parties(info.message().expect("the event carries a message"), "i32", 4);
  assert_eq!(sender_token, None, "deadLetters sender must be omitted");
  assert_eq!(recipient_token, format!("Actor[{missing_path}]"));
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}

#[test]
fn recreated_actor_at_same_path_gets_a_distinct_uid_in_dead_letter_info() {
  let mut spec = FraktorSpec::new("DeadLetterRebornUid");
  let mut probe = info_probe(&mut spec);
  let dead_letters = spec.system().dead_letters();

  let first = spec.system_mut().actor_of_named(echo_actor_props(), "reborn").unwrap();
  spec.test_kit_mut().watch(&first);
  first.tell(PoisonPill, spec.test_actor());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &first);

  first.tell(1_i32, dead_letters.clone());
  let first_info: Info = probe.expect_msg_type();
  assert_eq!(first_info.log_source(), first.path().to_string());
  let (first_sender, first_recipient) =
    parse_dead_letter_parties(first_info.message().expect("the event carries a message"), "i32", 1);
  assert_eq!(first_sender, None);
  let first_uid = parse_actor_uid(first_recipient, &first.path());

  let second = spec.system_mut().actor_of_named(echo_actor_props(), "reborn").unwrap();
  assert_eq!(first.path(), second.path());
  spec.test_kit_mut().watch(&second);
  second.tell(PoisonPill, spec.test_actor());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &second);

  second.tell(2_i32, dead_letters);
  let second_info: Info = probe.expect_msg_type();
  assert_eq!(second_info.log_source(), second.path().to_string());
  let (second_sender, second_recipient) =
    parse_dead_letter_parties(second_info.message().expect("the event carries a message"), "i32", 2);
  assert_eq!(second_sender, None);
  let second_uid = parse_actor_uid(second_recipient, &second.path());

  assert_ne!(first_uid, second_uid, "recreated actor at the same path must carry a distinct #uid");
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}

#[test]
fn default_listener_suspends_for_five_minutes_after_ten_messages() {
  let mut spec = FraktorSpec::new("DeadLetterLimit");
  let dead = stopped_echo(&mut spec);
  let mut probe = info_probe(&mut spec);
  for i in 0..11 {
    dead.tell(i, spec.test_actor());
  }
  for count in 1..=10 {
    let info: Info = probe.expect_msg_type();
    let suffix = if count == 10 { ", no more dead letters will be logged in next [5.000 min]" } else { "" };
    assert!(info
      .message()
      .is_some_and(|text| text.contains(&format!("[{count}] dead letters encountered{suffix}. If this is "))));
  }
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}

#[test]
fn terminated_subscriber_leaves_the_system_stream() {
  let mut spec = FraktorSpec::new("StopSubscriber");
  let actor = spec.system_mut().actor_of(echo_actor_props());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()));
  spec.test_kit_mut().watch(&actor);
  actor.tell(PoisonPill, spec.test_actor());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &actor);
  spec.system_mut().run_until_idle();
  assert!(stream.subscribe(Some(actor), EventClass::of::<i32>()));
}

struct SubscribeOnStart {
  stream: EventStream,
  starts: Arc<AtomicUsize>,
}
impl Actor for SubscribeOnStart {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert!(self.stream.subscribe(Some(context.self_ref()), EventClass::of::<i32>()));
    self.starts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
    };
    Ok(())
  }
}

#[test]
fn subscription_from_pre_start_is_watched_without_restarting_the_actor() {
  let mut spec = FraktorSpec::new("SubscribeOnStart");
  let stream = spec.system().event_stream();
  let mut errors = TestProbe::new(spec.system_mut());
  stream.subscribe(Some(errors.ref_handle()), EventClass::of::<Error>());
  let starts = Arc::new(AtomicUsize::new(0));
  let actor = spec.system_mut().actor_of(Props::new({
    let starts = starts.clone();
    let stream = stream.clone();
    move || SubscribeOnStart { starts: starts.clone(), stream: stream.clone() }
  }));
  actor.tell("ping", spec.test_actor());
  spec.expect_msg(&"pong");
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  errors.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  spec.system_mut().stop(&actor);
  spec.system_mut().run_until_idle();
  assert!(stream.subscribe(Some(actor), EventClass::of::<i32>()));
}

#[derive(Default)]
struct RecordedLogs(Mutex<Vec<String>>);
impl EventSink for RecordedLogs {
  fn publish(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().push(event.message().expect("the event carries a message").to_string());
  }
  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[test]
fn termination_with_pending_mail_emits_no_dead_letter_logs() {
  let mut system = ActorSystem::new("PendingMail", Arc::new(ChannelBoundary::new()));
  let logs = Arc::new(RecordedLogs::default());
  system.set_event_sink(logs.clone());
  let actor = system.actor_of(echo_actor_props());
  let sender = system.dead_letters();
  actor.tell(1_i32, sender.clone());
  system.terminate_and_run();
  actor.tell(2_i32, sender);
  assert!(!logs.0.lock().unwrap().iter().any(|s| s.contains("dead letters encountered")));
}

#[test]
fn replacement_listener_resolves_at_the_same_system_path() {
  let mut spec = FraktorSpec::new("ReplacementListenerPath");
  let system = spec.system_mut();
  let uri = "fraktor://ReplacementListenerPath/system/deadLetterListener";
  let path = ActorPath::from_string(uri).unwrap();
  let original = system.resolve_actor_ref(&path);
  let replacement = system.start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));
  assert_eq!(replacement.path().to_string(), uri);
  assert_ne!(original, replacement);
  assert_eq!(system.resolve_actor_ref(&path), replacement);
  assert_eq!(system.resolve_actor_ref(&path), replacement);

  let legacy = ActorPath::from_string("fraktor://ReplacementListenerPath/system/DeadLetterListener").unwrap();
  assert_ne!(system.resolve_actor_ref(&legacy), system.resolve_actor_ref(&legacy), "{legacy} must be unregistered");
}

#[test]
fn explicit_listener_replaces_the_default_listener() {
  let mut spec = FraktorSpec::new("ReplaceListener");
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));
  let mut probe = info_probe(&mut spec);
  let dead = stopped_echo(&mut spec);
  dead.tell(1_i32, spec.test_actor());
  let _: Info = probe.expect_msg_type();
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}

#[test]
fn stream_handles_accept_subscriptions_after_termination_and_drop() {
  for terminate in [true, false] {
    let mut system = ActorSystem::new("StreamHandle", Arc::new(ChannelBoundary::new()));
    let actor = system.actor_of(echo_actor_props());
    let stream = system.event_stream();
    if terminate {
      system.terminate_and_run();
    } else {
      drop(system);
    }
    assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()));
    assert!(stream.unsubscribe(Some(actor), EventClass::of::<i32>()));
  }

  // A stream made from the handle of a dropped system is a stream without a
  // system: Pekko's `initUnsubscriber` answers false when `sys` is null
  // (EventStream.scala:105-107), with or without initial subscribers. Making the
  // stream and initializing it must not panic.
  let mut system = ActorSystem::new("DroppedSystemStream", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let subscriber = system.actor_of(echo_actor_props());
  let unsubscriber = system.function_ref("unsubscriber", |_: Option<&ActorRef>, _: Message| {});
  drop(system);
  let empty = EventStream::new(weak.clone(), false);
  let subscribed = EventStream::new(weak, false);
  assert!(subscribed.subscribe(Some(subscriber), EventClass::of::<i32>()));
  let initialized = [empty.init_unsubscriber(unsubscriber.clone()), subscribed.init_unsubscriber(unsubscriber)];
  assert_eq!(initialized, [false, false]);
}

fn foreign_subscriber(owner: &str, publisher: &str) {
  let mut home = FraktorSpec::new(owner);
  let mut other = FraktorSpec::new(publisher);
  let stream = other.system().event_stream();
  let messages = Arc::new(Mutex::new(Vec::new()));
  let received = messages.clone();
  let collector = home.system_mut().function_ref("collector", move |_: Option<&ActorRef>, message: Message| {
    received.lock().unwrap().push(*message.downcast_ref::<i32>().unwrap());
  });
  stream.subscribe(Some(collector), EventClass::of::<i32>());
  stream.subscribe(Some(home.test_actor()), EventClass::of::<i32>());
  other.system_mut().run_until_idle();
  home.system_mut().run_until_idle();
  stream.publish(7_i32);
  assert_eq!(home.expect_msg_type::<i32>(), 7);
  assert_eq!(*messages.lock().unwrap(), [7]);
}

#[test]
fn other_system_subscribers_receive_publications() {
  foreign_subscriber("Owner", "Publisher");
}
#[test]
fn subscribers_from_another_system_with_the_same_name_receive_publications() {
  foreign_subscriber("Same", "Same");
}

#[test]
fn subscription_changes_on_another_thread_can_overlap_dispatch() {
  let mut system = ActorSystem::new("Concurrent", Arc::new(ChannelBoundary::new()));
  let actor = system.actor_of(echo_actor_props());
  let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});
  let stream = system.event_stream();
  let ready = Arc::new(Barrier::new(2));
  thread::scope(|scope| {
    let other = ready.clone();
    scope.spawn(move || {
      other.wait();
      for _ in 0..20_000 {
        stream.subscribe(Some(subscriber.clone()), EventClass::of::<i32>());
        stream.unsubscribe(Some(subscriber.clone()), EventClass::of::<i32>());
      }
    });
    ready.wait();
    let sender = system.dead_letters();
    for i in 0..20_000 {
      actor.tell(i, sender.clone());
      system.run_until_idle();
    }
  });
}

struct SubscribeSender(EventStream);
impl Actor for SubscribeSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"sub-sender") {
      self.0.subscribe(Some(context.sender()), EventClass::of::<i32>());
    };
    Ok(())
  }
}
#[test]
fn publication_completes_a_subscribed_ask() {
  let mut spec = FraktorSpec::new("AskSubscriber");
  let stream = spec.system().event_stream();
  let actor = spec.system_mut().actor_of(Props::new(move || SubscribeSender(stream.clone())));
  let reply = actor.ask("sub-sender");
  spec.system_mut().run_until_idle();
  assert!(!reply.is_completed());
  spec.system().event_stream().publish(5_i32);
  spec.system_mut().run_until_idle();
  assert!(reply.is_completed());
}

#[test]
fn concurrent_subscribers_can_change_channels_on_the_same_stream() {
  let mut spec = FraktorSpec::new("ConcurrentSubscribers");
  let start = Barrier::new(2);
  thread::scope(|scope| {
    for name in ["first", "second"] {
      let subscriber = spec.system_mut().function_ref(name, |_: Option<&ActorRef>, _: Message| {});
      let stream = spec.system().event_stream();
      let start = &start;
      scope.spawn(move || {
        start.wait();
        for _ in 0..20_000 {
          assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<i32>()));
          assert!(stream.unsubscribe(Some(subscriber.clone()), EventClass::of::<i32>()));
        }
      });
    }
  });
  spec.system_mut().run_until_idle();
}

#[test]
fn stopped_function_ref_and_probe_leave_the_system_stream() {
  let mut spec = FraktorSpec::new("FunctionSubscribers");
  let function = spec.system_mut().function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});
  let probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  let resubscribed = [function, probe.ref_handle()].map(|subscriber| {
    assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<i32>()));
    spec.system_mut().run_until_idle();
    spec.system_mut().stop(&subscriber);
    spec.system_mut().run_until_idle();
    stream.subscribe(Some(subscriber), EventClass::of::<i32>())
  });
  assert_eq!(resubscribed, [true, true]);
}

#[test]
fn stopped_function_refs_subscribed_after_stop_or_before_drain_leave_the_system_stream() {
  struct ChildFunctionRefActor(Arc<Mutex<Option<ActorRef>>>);

  impl Actor for ChildFunctionRefActor {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let fref = context.add_function_ref(|_: Option<&ActorRef>, _: Message| {});
      let handle = fref.as_actor_ref();
      context.remove_function_ref(&fref);
      *self.0.lock().unwrap() = Some(handle);
      Ok(())
    }
  }

  let mut spec = FraktorSpec::new("StoppedFunctionRefContracts");
  let stream = spec.system().event_stream();

  // 1. Subscribe a top-level function_ref after it has already stopped.
  let already_stopped = spec.system_mut().function_ref("alreadyStopped", |_: Option<&ActorRef>, _: Message| {});
  spec.system_mut().stop(&already_stopped);
  spec.system_mut().run_until_idle();
  assert!(stream.subscribe(Some(already_stopped.clone()), EventClass::of::<i32>()));
  spec.system_mut().run_until_idle();
  assert!(
    stream.subscribe(Some(already_stopped), EventClass::of::<i32>()),
    "a stopped top-level function_ref subscribed after stop must be auto-unsubscribed"
  );

  // 2. Subscribe a child add_function_ref after remove_function_ref.
  let slot = Arc::new(Mutex::new(None));
  let parent = spec.system_mut().actor_of(Props::new({
    let slot = slot.clone();
    move || ChildFunctionRefActor(slot.clone())
  }));
  let sender = spec.system().dead_letters();
  parent.tell((), sender);
  spec.system_mut().run_until_idle();
  let removed_child = slot.lock().unwrap().take().expect("actor created and removed its child function_ref");
  assert!(stream.subscribe(Some(removed_child.clone()), EventClass::of::<i32>()));
  spec.system_mut().run_until_idle();
  assert!(
    stream.subscribe(Some(removed_child), EventClass::of::<i32>()),
    "a removed child function_ref subscribed after removal must be auto-unsubscribed"
  );

  // 3. Subscribe then stop before run_until_idle drains the Register notice.
  let raced = spec.system_mut().function_ref("raced", |_: Option<&ActorRef>, _: Message| {});
  assert!(stream.subscribe(Some(raced.clone()), EventClass::of::<i32>()));
  spec.system_mut().stop(&raced);
  spec.system_mut().run_until_idle();
  assert!(
    stream.subscribe(Some(raced), EventClass::of::<i32>()),
    "a function_ref stopped before its Register notice drained must be auto-unsubscribed"
  );
}

#[test]
fn constructing_streams_on_another_thread_can_overlap_dispatch() {
  use std::panic::{catch_unwind, AssertUnwindSafe};
  use std::time::Instant;

  let mut system = ActorSystem::new("ConcurrentConstruction", Arc::new(ChannelBoundary::new()));
  let actor = system.actor_of(Props::empty());
  let sender = system.dead_letters();
  let weak = system.downgrade();
  let ready = Barrier::new(2);
  let done = AtomicBool::new(false);
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(30));
  thread::scope(|scope| {
    let worker = scope.spawn(|| {
      ready.wait();
      let mut made = 0;
      loop {
        EventStream::new(weak.clone(), false);
        made += 1;
        if done.load(Ordering::Acquire) || Instant::now() >= deadline {
          return made;
        }
      }
    });
    ready.wait();
    let dispatched = catch_unwind(AssertUnwindSafe(|| {
      for i in 0..20_000 {
        assert!(Instant::now() < deadline, "dispatch timed out");
        actor.tell(i, sender.clone());
        system.run_until_idle();
      }
    }));
    done.store(true, Ordering::Release);
    let made = worker.join().expect("stream construction panicked");
    assert!(made > 0);
    dispatched.expect("dispatch panicked during concurrent stream construction");
  });
}

#[test]
fn starting_a_debug_stream_reports_each_initial_subscriber_once() {
  let mut system = ActorSystem::new("InitialDebug", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  let logs = Arc::new(Mutex::new(Vec::new()));
  let recorded = logs.clone();
  let collector = system.function_ref("collector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Debug>() {
      if event.message().is_some_and(|text| text.starts_with("watching ")) {
        assert_eq!(event.log_source(), "EventStreamUnsubscriber");
      }
      recorded.lock().unwrap().push(event.message().expect("the event carries a message").to_owned());
    }
  });
  let actor = system.actor_of(echo_actor_props());
  stream.subscribe(Some(collector.clone()), EventClass::of::<Debug>());
  stream.subscribe(Some(actor.clone()), EventClass::of::<i32>());
  stream.start_unsubscriber();
  system.run_until_idle();
  let counts = [&collector, &actor].map(|target| {
    let prefix = format!("watching {target} ");
    logs.lock().unwrap().iter().filter(|message| message.starts_with(&prefix)).count()
  });
  assert_eq!(counts, [1, 1]);
  system.stop(&actor);
  system.run_until_idle();
  assert!(stream.subscribe(Some(actor), EventClass::of::<i32>()));
}

/// A started debug stream whose Debug events are recorded, with nothing left to
/// deliver.
fn recorded_debug_stream(system: &mut ActorSystem) -> (EventStream, Arc<Mutex<Vec<String>>>) {
  let stream = EventStream::new(system.downgrade(), true);
  stream.start_unsubscriber();
  let logs = Arc::new(Mutex::new(Vec::new()));
  let recorded = logs.clone();
  let collector = system.function_ref("collector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Debug>() {
      recorded.lock().unwrap().push(event.message().expect("the event carries a message").to_owned());
    }
  });
  stream.subscribe(Some(collector), EventClass::of::<Debug>());
  system.run_until_idle();
  (stream, logs)
}

/// The "watching" and "unwatching" lines about `target`, in publication order.
fn watch_events(logs: &Mutex<Vec<String>>, target: &ActorRef) -> Vec<&'static str> {
  let watching = format!("watching {target} ");
  let unwatching = format!("unwatching {target},");
  logs
    .lock()
    .unwrap()
    .iter()
    .filter_map(|message| {
      if message.starts_with(&watching) {
        Some("watching")
      } else if message.starts_with(&unwatching) {
        Some("unwatching")
      } else {
        None
      }
    })
    .collect()
}

#[test]
fn watching_debug_subscriber_can_create_a_function_ref_in_the_same_system() {
  use std::panic::{catch_unwind, AssertUnwindSafe};

  let mut system = ActorSystem::new("DebugReentry", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let stream = EventStream::new(weak.clone(), true);
  stream.start_unsubscriber();
  let actor = system.actor_of(echo_actor_props());
  let watching = format!("watching {actor} ");
  let count = Arc::new(AtomicUsize::new(0));
  let received = count.clone();
  let collector = system.function_ref("collector", move |_: Option<&ActorRef>, message: Message| {
    if message
      .downcast_ref::<Debug>()
      .is_some_and(|event| event.message().is_some_and(|text| text.starts_with(&watching)))
    {
      let _ = weak.function_ref("created_in_debug", |_: Option<&ActorRef>, _: Message| {});
      received.fetch_add(1, Ordering::Relaxed);
    }
  });
  stream.subscribe(Some(collector), EventClass::of::<Debug>());
  system.run_until_idle();

  stream.subscribe(Some(actor), EventClass::of::<i32>());
  let dispatched = catch_unwind(AssertUnwindSafe(|| system.run_until_idle()));
  assert_eq!((dispatched.is_ok(), system.is_terminated(), count.load(Ordering::Relaxed)), (true, false, 1));
}

#[test]
fn debug_subscriber_panic_allows_later_system_stream_cleanup() {
  use std::panic::{catch_unwind, AssertUnwindSafe};

  let mut system = ActorSystem::new("DebugSubscriberPanic", Arc::new(ChannelBoundary::new()));
  let debug_stream = EventStream::new(system.downgrade(), true);
  debug_stream.start_unsubscriber();
  let collector = system.function_ref("collector", |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message
        .downcast_ref::<Debug>()
        .is_some_and(|event| event.message().is_some_and(|text| text.starts_with("watching "))),
      "watching subscriber failed"
    );
  });
  debug_stream.subscribe(Some(collector), EventClass::of::<Debug>());
  let panic = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).unwrap_err();
  assert_eq!(panic.downcast_ref::<&str>(), Some(&"watching subscriber failed"));

  // Pekko publishes Debug from the unsubscriber actor (EventStreamUnsubscriber.scala:39-47).
  // A subscriber's failure therefore leaves the unsubscriber able to watch later subscribers.
  let stream = system.event_stream();
  let actor = system.actor_of(echo_actor_props());
  let class = EventClass::of::<i32>();
  assert!(stream.subscribe(Some(actor.clone()), class));
  system.run_until_idle();
  system.stop(&actor);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&actor));
  assert!(stream.subscribe(Some(actor), class), "the system stream retained the stopped subscriber");
}

#[test]
fn debug_stream_reports_watching_before_unwatching_for_back_to_back_changes() {
  let mut system = ActorSystem::new("DebugOrder", Arc::new(ChannelBoundary::new()));
  let (stream, logs) = recorded_debug_stream(&mut system);
  let actor = system.actor_of(echo_actor_props());
  stream.subscribe(Some(actor.clone()), EventClass::of::<i32>());
  stream.unsubscribe_all(Some(actor.clone()));
  system.run_until_idle();
  // Pekko's subscribe sends Register (EventStream.scala:60-65, :142-151) and the
  // unsubscribe that follows sends UnregisterIfNoMoreSubscribedChannels
  // (:84-89, :161-171) to the same unsubscriber. It publishes "watching" when it
  // takes the first (EventStreamUnsubscriber.scala:40-47) and "unwatching" when
  // it takes the second and finds no subscription (:49-57), so one sender's
  // order is kept.
  assert_eq!(watch_events(&logs, &actor), ["watching", "unwatching"]);
}

#[test]
fn debug_stream_reports_watching_for_each_repeated_subscription() {
  let mut system = ActorSystem::new("DebugRepeat", Arc::new(ChannelBoundary::new()));
  let (stream, logs) = recorded_debug_stream(&mut system);
  let actor = system.actor_of(echo_actor_props());
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()));
  assert!(!stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()));
  system.run_until_idle();
  // Pekko sends Register on every subscribe, before it knows whether the table
  // changes (EventStream.scala:60-65, :142-151), and the unsubscriber publishes
  // "watching" for each Register (EventStreamUnsubscriber.scala:40-47).
  assert_eq!(watch_events(&logs, &actor), ["watching", "watching"]);
}

fn termination_recorder(system: &mut ActorSystem) -> (ActorRef, Arc<Mutex<Vec<ActorRef>>>) {
  let targets = Arc::new(Mutex::new(Vec::new()));
  let recorded = targets.clone();
  let observer = system.function_ref("observer", move |_: Option<&ActorRef>, message: Message| {
    if let Some(termination) = message.downcast_ref::<Terminated>() {
      recorded.lock().unwrap().push(termination.target().clone());
    }
  });
  (observer, targets)
}

#[test]
fn guardian_subscription_lasts_until_guardian_termination() {
  let mut system = ActorSystem::new("GuardianSubscriber", Arc::new(ChannelBoundary::new()));
  let user = system.dead_letters().path().parent().with_child("user");
  let guardian = system.resolve_actor_ref(&user);
  let missing = system.resolve_actor_ref(&user.with_child("nobody"));
  let stream = system.event_stream();
  let (observer, targets) = termination_recorder(&mut system);
  system.watch(&observer, &guardian);
  for (target, removed) in [(&guardian, false), (&missing, true)] {
    assert!(stream.subscribe(Some(target.clone()), EventClass::of::<i32>()));
    system.run_until_idle();
    assert_eq!(stream.subscribe(Some(target.clone()), EventClass::of::<i32>()), removed, "{}", target.path());
  }
  // The child is watched after the guardian, so the order of the notices cannot
  // come from the order of the watches.
  let child = system.actor_of(echo_actor_props());
  system.watch(&observer, &child);
  system.run_until_idle();
  assert!(targets.lock().unwrap().is_empty());
  system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  // A Pekko actor stops its children and waits for them (FaultHandling.scala:180-211)
  // before `finishTerminate` tells its watchers (:247-266), so the child's
  // `Terminated` comes before the guardian's. A child tells its parent just
  // before its own watchers (:263-266), so parallel threads could in principle
  // overtake it; this system is driven by one thread.
  assert_eq!(*targets.lock().unwrap(), [child, guardian]);
}

#[test]
fn guardian_watch_made_while_its_child_stops_is_answered_after_the_child() {
  let mut system = ActorSystem::new("StoppingGuardian", Arc::new(ChannelBoundary::new()));
  let user = system.dead_letters().path().parent().with_child("user");
  let guardian = system.resolve_actor_ref(&user);
  let child = system.actor_of(echo_actor_props());
  let (observer, targets) = termination_recorder(&mut system);
  system.run_until_idle();
  system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
  // One step hands the PoisonPill to the guardian and leaves the child running.
  assert!(system.run_one());
  assert!(!system.is_actor_terminated(&child));
  system.watch(&observer, &guardian);
  system.watch(&observer, &child);
  system.run_until_idle();
  // A terminating Pekko actor still adds a new watcher (DeathWatch.scala:183-191)
  // and tells it only after the children have stopped
  // (FaultHandling.scala:180-211, :247-266; DeathWatch.scala:134-158), not at
  // once.
  assert_eq!(*targets.lock().unwrap(), [child, guardian]);
}

struct InitStream {
  initial: ActorRef,
  observer: ActorRef,
  result: Arc<Mutex<Option<(EventStream, bool)>>>,
}

impl Actor for InitStream {
  fn receive(&mut self, context: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let stream = EventStream::new(context.system(), false);
    stream.subscribe(Some(self.initial.clone()), EventClass::of::<i32>());
    let initialized = stream.init_unsubscriber(self.observer.clone());
    *self.result.lock().unwrap() = Some((stream, initialized));
    Ok(())
  }
}

#[test]
fn stream_initialized_inside_actor_watches_initial_and_later_subscribers() {
  let mut system = ActorSystem::new("ActorInitializedStream", Arc::new(ChannelBoundary::new()));
  let first = system.actor_of(echo_actor_props());
  let (observer, targets) = termination_recorder(&mut system);
  let result = Arc::new(Mutex::new(None));
  let slot = result.clone();
  let initial = first.clone();
  let builder = system.actor_of(Props::new(move || InitStream {
    initial: initial.clone(),
    observer: observer.clone(),
    result: slot.clone(),
  }));
  builder.tell("init", system.dead_letters());
  system.run_until_idle();
  let (stream, initialized) = result.lock().unwrap().take().unwrap();
  assert!(initialized);
  system.stop(&first);
  system.run_until_idle();
  let initial_notifications = targets.lock().unwrap().clone();
  let later = system.actor_of(echo_actor_props());
  stream.subscribe(Some(later.clone()), EventClass::of::<i32>());
  system.run_until_idle();
  system.stop(&later);
  system.run_until_idle();
  assert_eq!(initial_notifications.as_slice(), std::slice::from_ref(&first));
  assert_eq!(*targets.lock().unwrap(), [first, later]);
}

#[test]
fn run_one_counts_subscription_notice_and_ordinary_delivery() {
  struct CountDeliveries(Arc<AtomicUsize>);
  impl Actor for CountDeliveries {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      self.0.fetch_add(1, Ordering::Relaxed);
      Ok(())
    }
  }
  for weak_entry in [false, true] {
    for ordinary in [false, true] {
      let mut system = ActorSystem::new("NoticeDispatch", Arc::new(ChannelBoundary::new()));
      let delivered = Arc::new(AtomicUsize::new(0));
      let counter = delivered.clone();
      let actor = system.actor_of(Props::new(move || CountDeliveries(counter.clone())));
      let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});
      system.run_until_idle();
      system.event_stream().subscribe(Some(subscriber), EventClass::of::<i32>());
      if ordinary {
        actor.tell(42_i32, system.dead_letters());
      }
      let weak = system.downgrade();
      let mut run = || if weak_entry { weak.run_one() } else { system.run_one() };
      assert!(run());
      assert_eq!(run(), ordinary);
      assert!(!run());
      assert_eq!(delivered.load(Ordering::Relaxed), usize::from(ordinary));
    }
  }
}

// Pekko has no manually stepped dispatcher, so this fixes the port's own
// `run_one` contract: a notice posted after the call has polled the boundary
// waits for the next call.
#[test]
fn run_one_leaves_a_notice_posted_during_the_call_for_the_next_one() {
  for weak_entry in [false, true] {
    let mut system = ActorSystem::new("NoticeAfterPoll", Arc::new(ChannelBoundary::new()));
    system.run_until_idle();
    let starts = Arc::new(AtomicUsize::new(0));
    let counter = starts.clone();
    let stream = system.event_stream();
    system.actor_of(Props::new(move || SubscribeOnStart { stream: stream.clone(), starts: counter.clone() }));
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    let weak = system.downgrade();
    let mut run = || if weak_entry { weak.run_one() } else { system.run_one() };
    // The first call creates the actor, whose `pre_start` posts the notice, and
    // delivers neither a message nor an envelope.
    assert!(!run());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert!(run());
    assert!(!run());
  }
}

const DEBUG_WAIT: Duration = Duration::from_secs(5);

/// Pause the driver before recording the first matching Debug line. Other
/// publications can enter the same callback while that driver is waiting.
fn pause_debug(
  system: &mut ActorSystem,
  stream: &EventStream,
  prefix: String,
  logs: Arc<Mutex<Vec<String>>>,
) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
  use std::sync::mpsc::channel;
  let (entered, arrival) = channel();
  let (resume, release) = channel();
  let release = Mutex::new(Some(release));
  let collector = system.function_ref("pausingCollector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      if debug.message().is_some_and(|text| text.starts_with(&prefix)) {
        let gate = release.lock().unwrap().take();
        if let Some(gate) = gate {
          entered.send(()).unwrap();
          gate.recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT)).expect("driver was not released");
        }
      }
      logs.lock().unwrap().push(debug.message().expect("the event carries a message").to_owned());
    }
  });
  stream.subscribe(Some(collector), EventClass::of::<Debug>());
  system.run_until_idle();
  (arrival, resume)
}

#[test]
fn stale_unregister_preserves_the_resubscribed_watch() {
  let mut system = ActorSystem::new("Resubscribed", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let stream = EventStream::new(weak.clone(), true);
  stream.start_unsubscriber();
  let target = system.actor_of(echo_actor_props());
  let logs = Arc::new(Mutex::new(Vec::new()));
  let (arrival, resume) = pause_debug(&mut system, &stream, format!("unwatching {target},"), logs.clone());
  let class = EventClass::of::<i32>();
  stream.subscribe(Some(target.clone()), class);
  system.run_until_idle();
  stream.unsubscribe_all(Some(target.clone()));
  let driver = thread::spawn(move || weak.run_until_idle());
  arrival.recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT)).unwrap();
  assert!(stream.subscribe(Some(target.clone()), class));
  system.run_one();
  resume.send(()).unwrap();
  driver.join().unwrap();
  logs.lock().unwrap().clear();
  system.stop(&target);
  system.run_until_idle();
  let line = format!("unsubscribing {target} from all channels");
  let count = logs.lock().unwrap().iter().filter(|msg| *msg == &line).count();
  assert_eq!((count, stream.unsubscribe(Some(target), class)), (1, false));
}

#[test]
fn concurrent_unregister_follows_register() {
  let mut system = ActorSystem::new("RegistrationOrder", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let stream = EventStream::new(weak.clone(), true);
  let (observer, notices) = termination_recorder(&mut system);
  assert!(stream.init_unsubscriber(observer));
  let target = system.actor_of(echo_actor_props());
  let logs = Arc::new(Mutex::new(Vec::new()));
  let (arrival, resume) = pause_debug(&mut system, &stream, format!("watching {target} "), logs.clone());
  stream.subscribe(Some(target.clone()), EventClass::of::<i32>());
  let driver = thread::spawn(move || weak.run_until_idle());
  arrival.recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT)).unwrap();
  stream.unsubscribe_all(Some(target.clone()));
  system.run_one();
  resume.send(()).unwrap();
  driver.join().unwrap();
  system.stop(&target);
  system.run_until_idle();
  let count = notices.lock().unwrap().iter().filter(|actor| *actor == &target).count();
  assert_eq!((watch_events(&logs, &target), count), (vec!["watching", "unwatching"], 0));
}

#[test]
fn weak_drivers_return_when_the_system_drops_during_watching() {
  let returned = [false, true].map(|drain| {
    let mut system = ActorSystem::new("DropDuringDebug", Arc::new(ChannelBoundary::new()));
    let weak = system.downgrade();
    let stream = EventStream::new(weak.clone(), true);
    stream.start_unsubscriber();
    let target = system.actor_of(echo_actor_props());
    let (arrival, resume) =
      pause_debug(&mut system, &stream, format!("watching {target} "), Arc::new(Mutex::new(Vec::new())));
    stream.subscribe(Some(target), EventClass::of::<i32>());
    let driver = thread::spawn(move || {
      if drain {
        weak.run_until_idle();
      } else {
        weak.run_one();
      }
    });
    arrival.recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT)).unwrap();
    drop(system);
    resume.send(()).unwrap();
    driver.join().is_ok()
  });
  assert_eq!(returned, [true, true], "run_one and run_until_idle should return");
}

/// Bound the whole interleaving as well as each channel wait, including a driver
/// that might otherwise never return from run_until_idle.
fn within_debug_deadline(scenario: impl FnOnce() + Send + 'static) {
  use std::sync::mpsc::{channel, RecvTimeoutError};
  let (finished, result) = channel();
  let driver = thread::spawn(move || {
    scenario();
    let _ = finished.send(());
  });
  assert!(
    result.recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT * 4)) != Err(RecvTimeoutError::Timeout),
    "timed out driving the event stream"
  );
  if let Err(cause) = driver.join() {
    panic::resume_unwind(cause);
  }
}

struct PausedWatching {
  stream: EventStream,
  target: ActorRef,
  logs: Arc<Mutex<Vec<String>>>,
  resume: mpsc::Sender<()>,
  driver: thread::JoinHandle<()>,
}

impl PausedWatching {
  fn start(system: &mut ActorSystem, drain: bool) -> Self {
    let weak = system.downgrade();
    let stream = EventStream::new(weak.clone(), true);
    stream.start_unsubscriber();
    let target = system.actor_of(echo_actor_props());
    let logs = Arc::new(Mutex::new(Vec::new()));
    let (arrival, resume) = pause_debug(system, &stream, format!("watching {target} "), logs.clone());
    stream.subscribe(Some(target.clone()), EventClass::of::<i32>());
    let driver = thread::spawn(move || {
      if drain {
        weak.run_until_idle();
      } else {
        assert!(weak.run_one());
      }
    });
    arrival
      .recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT))
      .expect("watching did not reach the subscriber");
    Self { stream, target, logs, resume, driver }
  }

  fn release(self) -> thread::Result<EventStream> {
    self.resume.send(()).expect("watching subscriber exited before release");
    self.driver.join()?;
    Ok(self.stream)
  }
}

#[test]
fn held_register_precedes_a_register_already_polled_by_the_dispatcher() {
  within_debug_deadline(|| {
    let mut system = ActorSystem::new("RegisterOrder", Arc::new(ChannelBoundary::new()));
    let first = PausedWatching::start(&mut system, false);
    let second = system.actor_of(echo_actor_props());
    let third = system.actor_of(echo_actor_props());
    let class = EventClass::of::<i32>();
    first.stream.subscribe(Some(second.clone()), class);
    assert!(!system.run_one(), "the second Register must wait for the first");

    // The next step polls the third Register, but spends its delivery on the echo.
    first.target.tell(1_i32, system.dead_letters());
    first.stream.subscribe(Some(third.clone()), class);
    assert!(system.run_one());
    let prefixes = [&first.target, &second, &third].map(|actor| format!("watching {actor} "));
    let logs = first.logs.clone();
    let _stream = first.release().unwrap(); // Keep the bus alive while the two waiting registrations drain.
    system.run_until_idle();
    let order: Vec<_> = logs
      .lock()
      .unwrap()
      .iter()
      .filter_map(|line| {
        prefixes.iter().position(|prefix| line.starts_with(prefix)).map(|index| ["G", "A", "B"][index])
      })
      .collect();
    assert_eq!(order, ["G", "A", "B"]);
  });
}

#[test]
fn system_stream_cleans_up_while_another_stream_is_publishing_debug() {
  within_debug_deadline(|| {
    let mut system = ActorSystem::new("IndependentStreams", Arc::new(ChannelBoundary::new()));
    let first = PausedWatching::start(&mut system, false);
    let target = system.actor_of(echo_actor_props());
    let stream = system.event_stream();
    let class = EventClass::of::<i32>();
    stream.subscribe(Some(target.clone()), class);
    system.run_until_idle();
    system.stop(&target);
    system.run_until_idle();
    let still_subscribed = stream.unsubscribe(Some(target), class);
    first.release().unwrap();
    assert!(!still_subscribed, "the default stream retained its stopped subscriber while watching was paused");
  });
}

#[test]
fn debug_publisher_returns_while_a_second_driver_holds_the_executor() {
  within_debug_deadline(|| {
    for drain in [false, true] {
      let mut system = ActorSystem::new("ConcurrentDrivers", Arc::new(ChannelBoundary::new()));
      let first = PausedWatching::start(&mut system, drain);
      let target = first.target.clone();
      let (entered, arrival) = mpsc::channel();
      let (resume, release) = mpsc::channel();
      let release = Mutex::new(release);
      let reply = system.function_ref("blockingReply", move |_: Option<&ActorRef>, _: Message| {
        entered.send(()).unwrap();
        release
          .lock()
          .unwrap()
          .recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT))
          .expect("reply handler was not released");
      });
      target.tell(1_i32, reply);
      let weak = system.downgrade();
      let second = thread::spawn(move || weak.run_one());
      arrival
        .recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT))
        .expect("second driver did not enter the reply handler");
      let publication = first.release();
      resume.send(()).unwrap();
      assert!(second.join().unwrap());
      let stream = publication.unwrap_or_else(|cause| panic::resume_unwind(cause));
      system.run_until_idle();
      system.stop(&target);
      system.run_until_idle();
      assert!(!stream.unsubscribe(Some(target), EventClass::of::<i32>()));
    }
  });
}

fn panic_on_first_watching<const N: usize>(
  system: &mut ActorSystem,
  stream: &EventStream,
  target: &ActorRef,
  names: [&str; N],
  on_resume: impl Fn() + Send + Sync + 'static,
) -> Arc<Mutex<[usize; N]>> {
  let prefix = format!("watching {target} ");
  let deliveries = Arc::new(Mutex::new([0; N]));
  let on_resume = Arc::new(on_resume);
  for (index, name) in names.into_iter().enumerate() {
    let prefix = prefix.clone();
    let counts = deliveries.clone();
    let on_resume = on_resume.clone();
    let recipient = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
      if message
        .downcast_ref::<Debug>()
        .is_some_and(|event| event.message().is_some_and(|text| text.starts_with(&prefix)))
      {
        let first = {
          let mut counts = counts.lock().unwrap();
          let first = *counts == [0; N];
          counts[index] += 1;
          first
        };
        assert!(!first, "first watching recipient failed");
        on_resume();
      }
    });
    stream.subscribe(Some(recipient), EventClass::of::<Debug>());
  }
  system.run_until_idle();
  deliveries
}

#[test]
fn watching_resumes_at_each_unsent_recipient_after_a_subscriber_panics() {
  within_debug_deadline(|| {
    let mut system = ActorSystem::new("ResumeWatching", Arc::new(ChannelBoundary::new()));
    let stream = EventStream::new(system.downgrade(), true);
    stream.start_unsubscriber();
    let target = system.actor_of(echo_actor_props());
    let deliveries = panic_on_first_watching(&mut system, &stream, &target, ["one", "two", "three"], || {});
    let class = EventClass::of::<i32>();
    stream.subscribe(Some(target.clone()), class);
    let cause = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_until_idle())).unwrap_err();
    assert_eq!(cause.downcast_ref::<&str>(), Some(&"first watching recipient failed"));
    system.run_until_idle();
    assert_eq!(*deliveries.lock().unwrap(), [1, 1, 1], "each recipient must be attempted exactly once");
    system.stop(&target);
    system.run_until_idle();
    assert!(!stream.unsubscribe(Some(target), class));
  });
}

#[test]
fn terminating_during_watching_discards_later_registers() {
  within_debug_deadline(|| {
    for drain in [false, true] {
      let mut system = ActorSystem::new("TerminateDuringWatching", Arc::new(ChannelBoundary::new()));
      let first = PausedWatching::start(&mut system, drain);
      let target = system.actor_of(echo_actor_props());
      first.stream.subscribe(Some(target.clone()), EventClass::of::<i32>());
      system.run_one();
      system.terminate_and_run();
      let logs = first.logs.clone();
      first.release().unwrap();
      assert!(!system.run_one());
      assert!(watch_events(&logs, &target).is_empty(), "termination must discard the waiting Register");
    }
  });
}

#[test]
fn terminate_closes_peer_before_dropping_held_function_ref() {
  struct SendOnDrop {
    peer: ActorRef,
    dropped: Arc<AtomicBool>,
  }

  impl Drop for SendOnDrop {
    fn drop(&mut self) {
      self.dropped.store(true, Ordering::SeqCst);
      self.peer.tell(1_i32, self.peer.clone());
    }
  }

  within_debug_deadline(|| {
    let mut system = ActorSystem::new("CloseBeforeDrop", Arc::new(ChannelBoundary::new()));
    let first = PausedWatching::start(&mut system, false);
    let deliveries = Arc::new(AtomicUsize::new(0));
    let count = deliveries.clone();
    let peer = system.function_ref("peer", move |_: Option<&ActorRef>, _: Message| {
      count.fetch_add(1, Ordering::SeqCst);
    });
    let dropped = Arc::new(AtomicBool::new(false));
    let captured = SendOnDrop { peer, dropped: dropped.clone() };
    let held = system.function_ref("held", move |_: Option<&ActorRef>, _: Message| {
      let _capture = &captured;
    });
    first.stream.subscribe(Some(held.clone()), EventClass::of::<i32>());
    assert!(!system.run_one());
    first.stream.unsubscribe_all(Some(held.clone()));
    assert!(!system.run_one());
    system.stop(&held);
    drop(held);
    assert!(!dropped.load(Ordering::SeqCst));
    system.terminate_and_run();
    assert!(system.is_terminated());
    assert!(dropped.load(Ordering::SeqCst));
    first.release().unwrap();
    assert_eq!(deliveries.load(Ordering::SeqCst), 0, "peer received a message during termination");
  });
}

fn step_after_watching_panic(use_weak: bool, queue_echo: bool) -> (bool, usize) {
  let mut system = ActorSystem::new("ResumeStep", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let stream = EventStream::new(weak.clone(), true);
  stream.start_unsubscriber();
  let target = system.actor_of(echo_actor_props());
  let replies = Arc::new(AtomicUsize::new(0));
  let count = replies.clone();
  let reply = system.function_ref("reply", move |_: Option<&ActorRef>, _: Message| {
    count.fetch_add(1, Ordering::SeqCst);
  });
  let attempts = panic_on_first_watching(&mut system, &stream, &target, ["one", "two"], || {});
  stream.subscribe(Some(target.clone()), EventClass::of::<i32>());
  let cause = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_one())).unwrap_err();
  assert_eq!(cause.downcast_ref::<&str>(), Some(&"first watching recipient failed"));
  if queue_echo {
    target.tell(1_i32, reply);
  }
  let delivered = if use_weak { weak.run_one() } else { system.run_one() };
  assert_eq!(*attempts.lock().unwrap(), [1, 1]);
  (delivered, replies.load(Ordering::SeqCst))
}

#[test]
fn run_one_resuming_debug_only_reports_no_delivery() {
  assert_eq!([false, true].map(|weak| step_after_watching_panic(weak, false)), [(false, 0); 2]);
}

#[test]
fn run_one_resuming_debug_with_a_queued_message_delivers_it() {
  assert_eq!([false, true].map(|weak| step_after_watching_panic(weak, true)), [(true, 1); 2]);
}

#[test]
fn run_one_resuming_debug_returns_while_a_second_driver_holds_the_executor() {
  within_debug_deadline(|| {
    let results = [false, true].map(|use_weak| {
      let mut system = ActorSystem::new("ResumeConcurrent", Arc::new(ChannelBoundary::new()));
      let weak = system.downgrade();
      let stream = EventStream::new(weak.clone(), true);
      stream.start_unsubscriber();
      let target = system.actor_of(echo_actor_props());
      let (debug_entered, wait_for_debug) = mpsc::channel();
      let (reply_entered, wait_for_reply) = mpsc::channel();
      let (release_reply, wait_for_return) = mpsc::channel();
      let wait_for_reply = Mutex::new(wait_for_reply);
      let wait_for_return = Mutex::new(wait_for_return);
      let reply = system.function_ref("blockingReply", move |_: Option<&ActorRef>, _: Message| {
        reply_entered.send(()).unwrap();
        wait_for_return
          .lock()
          .unwrap()
          .recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT))
          .expect("resuming driver did not return");
      });
      let attempts = panic_on_first_watching(&mut system, &stream, &target, ["one", "two"], move || {
        debug_entered.send(()).unwrap();
        wait_for_reply
          .lock()
          .unwrap()
          .recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT))
          .expect("second driver did not enter reply");
      });
      let class = EventClass::of::<i32>();
      stream.subscribe(Some(target.clone()), class);
      let cause = panic::catch_unwind(panic::AssertUnwindSafe(|| system.run_one())).unwrap_err();
      assert_eq!(cause.downcast_ref::<&str>(), Some(&"first watching recipient failed"));

      let echo = target.clone();
      let second_driver = weak.clone();
      let second = thread::spawn(move || {
        wait_for_debug
          .recv_timeout(TestTimeFactor::from_env().dilated(DEBUG_WAIT))
          .expect("Debug publication did not resume");
        echo.tell(1_i32, reply);
        second_driver.run_one()
      });
      let result =
        panic::catch_unwind(panic::AssertUnwindSafe(|| if use_weak { weak.run_one() } else { system.run_one() }));
      release_reply.send(()).unwrap();
      assert!(second.join().unwrap());
      system.run_until_idle();
      assert_eq!(*attempts.lock().unwrap(), [1, 1]);
      system.stop(&target);
      system.run_until_idle();
      assert!(!stream.unsubscribe(Some(target), class));
      result.ok()
    });
    assert_eq!(results, [Some(false); 2], "strong and weak run_one must return without a delivery");
  });
}

type RecordedDebug = (String, i32, String);

fn debug_collector(system: &mut ActorSystem, name: &str) -> (ActorRef, Arc<Mutex<Vec<RecordedDebug>>>) {
  let events = Arc::new(Mutex::new(Vec::new()));
  let recorded = events.clone();
  let collector = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Debug>() {
      recorded.lock().unwrap().push((
        event.log_source().to_owned(),
        event.log_class(),
        event.message().expect("the event carries a message").to_owned(),
      ));
    }
  });
  (collector, events)
}

fn named_termination_recorder(system: &mut ActorSystem, name: &str) -> (ActorRef, Arc<Mutex<Vec<ActorRef>>>) {
  let targets = Arc::new(Mutex::new(Vec::new()));
  let recorded = targets.clone();
  let observer = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
    if let Some(termination) = message.downcast_ref::<Terminated>() {
      recorded.lock().unwrap().push(termination.target().clone());
    }
  });
  (observer, targets)
}

#[test]
fn init_unsubscriber_publishes_debug_before_watching_initial_subscribers() {
  let mut system = ActorSystem::new("InitUnsubscriberDebug", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  let (collector, events) = debug_collector(&mut system, "debugCollector");
  let actor = system.actor_of(echo_actor_props());
  assert!(stream.subscribe(Some(collector.clone()), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()));
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<bool>()));
  system.run_until_idle();
  events.lock().unwrap().clear();

  let (u1, u1_terminated) = named_termination_recorder(&mut system, "unsubscriber-1");
  assert!(stream.init_unsubscriber(u1.clone()));
  system.run_until_idle();

  let observed = events.lock().unwrap().clone();
  let expected_init = (
    String::from("EventStream"),
    0,
    format!("initialized unsubscriber to: {u1}, registering 2 initial subscribers with it"),
  );
  assert_eq!(
    observed.first(),
    Some(&expected_init),
    "init_unsubscriber must publish the initialization Debug event first (observed {} events: {observed:?})",
    observed.len(),
  );
  assert_eq!(observed.len(), 3, "expected 1 initialization and 2 watching Debug events: {observed:?}");

  let mut actual_watching = observed[1..].to_vec();
  let mut expected_watching = vec![
    (
      String::from("EventStreamUnsubscriber"),
      0,
      format!("watching {collector} in order to unsubscribe from EventStream when it terminates"),
    ),
    (
      String::from("EventStreamUnsubscriber"),
      0,
      format!("watching {actor} in order to unsubscribe from EventStream when it terminates"),
    ),
  ];
  actual_watching.sort();
  expected_watching.sort();
  assert_eq!(actual_watching, expected_watching);

  events.lock().unwrap().clear();
  let (u2, u2_terminated) = named_termination_recorder(&mut system, "unsubscriber-2");
  assert!(!stream.init_unsubscriber(u2));
  system.run_until_idle();
  let second_init_events = events.lock().unwrap().clone();
  assert!(
    !second_init_events
      .iter()
      .any(|(_, _, message)| message.starts_with("initialized unsubscriber to:") || message.starts_with("watching ")),
    "second init_unsubscriber must not emit initialized or watching Debug events: {second_init_events:?}",
  );

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(*u1_terminated.lock().unwrap(), [actor]);
  assert!(u2_terminated.lock().unwrap().is_empty());
}

#[test]
fn init_unsubscriber_with_debug_disabled_emits_no_debug_events_and_watches_subscribers() {
  let mut system = ActorSystem::new("InitUnsubscriberNoDebug", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), false);
  let (collector, events) = debug_collector(&mut system, "debugCollector");
  let actor = system.actor_of(echo_actor_props());
  assert!(stream.subscribe(Some(collector), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()));
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<bool>()));

  stream.publish(Debug::new(String::from("Probe"), 7, "debug-channel-alive"));
  system.run_until_idle();
  assert_eq!(*events.lock().unwrap(), [(String::from("Probe"), 7, String::from("debug-channel-alive"))]);
  events.lock().unwrap().clear();

  let (u1, u1_terminated) = named_termination_recorder(&mut system, "unsubscriber-1");
  assert!(stream.init_unsubscriber(u1));
  system.run_until_idle();
  assert!(events.lock().unwrap().is_empty());

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(*u1_terminated.lock().unwrap(), [actor]);
}

#[test]
fn init_unsubscriber_on_empty_debug_stream_succeeds_once_without_panicking() {
  let mut system = ActorSystem::new("InitUnsubscriberEmptyDebug", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  let (u1, _) = named_termination_recorder(&mut system, "unsubscriber-1");
  let (u2, _) = named_termination_recorder(&mut system, "unsubscriber-2");
  assert!(stream.init_unsubscriber(u1));
  system.run_until_idle();
  assert!(!stream.init_unsubscriber(u2));
  system.run_until_idle();
}

#[test]
fn init_unsubscriber_on_dropped_debug_stream_returns_false_and_emits_no_debug() {
  let mut dropped_system = ActorSystem::new("DroppedDebugStream", Arc::new(ChannelBoundary::new()));
  let weak = dropped_system.downgrade();
  let subscriber = dropped_system.actor_of(echo_actor_props());
  let unsubscriber = dropped_system.function_ref("unsubscriber", |_: Option<&ActorRef>, _: Message| {});
  drop(dropped_system);

  let mut observer_system = ActorSystem::new("DroppedDebugObserver", Arc::new(ChannelBoundary::new()));
  let (collector, events) = debug_collector(&mut observer_system, "debugCollector");

  let empty = EventStream::new(weak.clone(), true);
  let subscribed = EventStream::new(weak, true);
  assert!(subscribed.subscribe(Some(collector), EventClass::of::<Debug>()));
  assert!(subscribed.subscribe(Some(subscriber), EventClass::of::<i32>()));
  observer_system.run_until_idle();
  assert!(!events.lock().unwrap().is_empty(), "debug collector must observe publications on the dropped-system stream");
  events.lock().unwrap().clear();

  let initialized = [empty.init_unsubscriber(unsubscriber.clone()), subscribed.init_unsubscriber(unsubscriber)];
  observer_system.run_until_idle();
  assert_eq!(initialized, [false, false]);
  assert!(events.lock().unwrap().is_empty());
}

#[test]
fn concurrent_init_unsubscriber_elects_single_winner_and_reports_losers() {
  const ROUNDS: usize = 24;
  const THREADS: usize = 8;

  for round in 0..ROUNDS {
    let mut system = ActorSystem::new("ConcurrentInitUnsubscriber", Arc::new(ChannelBoundary::new()));
    let stream = EventStream::new(system.downgrade(), true);
    let (collector, events) = debug_collector(&mut system, "debugCollector");
    let subject = system.actor_of(echo_actor_props());
    assert!(stream.subscribe(Some(collector.clone()), EventClass::of::<Debug>()));
    assert!(stream.subscribe(Some(subject.clone()), EventClass::of::<i32>()));
    system.run_until_idle();
    events.lock().unwrap().clear();

    let candidates: Vec<_> =
      (0..THREADS).map(|index| named_termination_recorder(&mut system, &format!("unsubscriber-{index}"))).collect();
    let barrier = Barrier::new(THREADS);
    let outcomes: Vec<bool> = thread::scope(|scope| {
      let handles: Vec<_> = candidates
        .iter()
        .map(|(candidate, _)| {
          let stream = stream.clone();
          let candidate = candidate.clone();
          let barrier = &barrier;
          scope.spawn(move || {
            barrier.wait();
            stream.init_unsubscriber(candidate)
          })
        })
        .collect();
      handles.into_iter().map(|handle| handle.join().expect("caller thread panicked")).collect()
    });
    system.run_until_idle();

    let winners: Vec<usize> = outcomes.iter().enumerate().filter_map(|(index, &won)| won.then_some(index)).collect();
    let losers = outcomes.iter().filter(|&&won| !won).count();
    assert_eq!(
      (winners.len(), losers),
      (1, THREADS - 1),
      "round {round}: expected exactly 1 winner and {} losers, got winners={winners:?}",
      THREADS - 1,
    );
    let winner_idx = winners[0];
    let winner_ref = &candidates[winner_idx].0;

    let observed = events.lock().unwrap().clone();
    let init_events: Vec<_> =
      observed.iter().filter(|(_, _, message)| message.starts_with("initialized unsubscriber to:")).cloned().collect();
    let expected_init = vec![(
      String::from("EventStream"),
      0,
      format!("initialized unsubscriber to: {winner_ref}, registering 2 initial subscribers with it"),
    )];
    assert_eq!(
      init_events,
      expected_init,
      "round {round}: expected exactly 1 initialization Debug event for winner {}",
      winner_ref.path(),
    );

    let mut loser_events: Vec<_> =
      observed.iter().filter(|(_, _, message)| message.starts_with("not using unsubscriber ")).cloned().collect();
    let mut expected_losers: Vec<_> = candidates
      .iter()
      .enumerate()
      .filter(|(index, _)| *index != winner_idx)
      .map(|(_, (loser_ref, _))| {
        (
          String::from("EventStream"),
          0,
          format!("not using unsubscriber {loser_ref}, because already initialized with {winner_ref}"),
        )
      })
      .collect();
    loser_events.sort();
    expected_losers.sort();
    assert_eq!(
      loser_events,
      expected_losers,
      "round {round}: expected exactly {} loser Debug events naming winner {}",
      THREADS - 1,
      winner_ref.path(),
    );

    let mut watching_events: Vec<_> =
      observed.iter().filter(|(_, _, message)| message.starts_with("watching ")).cloned().collect();
    let mut expected_watching = vec![
      (
        String::from("EventStreamUnsubscriber"),
        0,
        format!("watching {collector} in order to unsubscribe from EventStream when it terminates"),
      ),
      (
        String::from("EventStreamUnsubscriber"),
        0,
        format!("watching {subject} in order to unsubscribe from EventStream when it terminates"),
      ),
    ];
    watching_events.sort();
    expected_watching.sort();
    assert_eq!(
      watching_events, expected_watching,
      "round {round}: expected initial subscribers to be watched once each",
    );
    assert_eq!(observed.len(), THREADS + 2, "round {round}: unexpected extra Debug events: {observed:?}",);

    system.stop(&subject);
    system.run_until_idle();
    for (index, (_, terminated)) in candidates.iter().enumerate() {
      if index == winner_idx {
        assert_eq!(
          terminated.lock().unwrap().as_slice(),
          std::slice::from_ref(&subject),
          "round {round}: winner {index} must receive Terminated for subject once",
        );
      } else {
        assert!(terminated.lock().unwrap().is_empty(), "round {round}: loser {index} must not receive Terminated",);
      }
    }
  }
}

#[test]
fn second_init_unsubscriber_publishes_not_using_debug_without_watching() {
  let mut system = ActorSystem::new("SecondInitLoserDebug", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  let (collector, events) = debug_collector(&mut system, "debugCollector");
  let subject = system.actor_of(echo_actor_props());
  assert!(stream.subscribe(Some(collector), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(subject.clone()), EventClass::of::<i32>()));
  system.run_until_idle();
  events.lock().unwrap().clear();

  let (u1, u1_terminated) = named_termination_recorder(&mut system, "unsubscriber-1");
  assert!(stream.init_unsubscriber(u1.clone()));
  system.run_until_idle();
  events.lock().unwrap().clear();

  let (u2, u2_terminated) = named_termination_recorder(&mut system, "unsubscriber-2");
  assert!(!stream.init_unsubscriber(u2.clone()));
  system.run_until_idle();

  let observed = events.lock().unwrap().clone();
  let expected = vec![(
    String::from("EventStream"),
    0,
    format!("not using unsubscriber {u2}, because already initialized with {u1}"),
  )];
  assert_eq!(
    observed, expected,
    "second init_unsubscriber must emit exactly 1 loser Debug event and 0 watching Debug events",
  );

  system.stop(&subject);
  system.run_until_idle();
  assert_eq!(*u1_terminated.lock().unwrap(), [subject]);
  assert!(u2_terminated.lock().unwrap().is_empty());
}

#[test]
fn init_unsubscriber_after_start_unsubscriber_publishes_not_using_debug() {
  const SYSTEM_NAME: &str = "InitAfterStartLoserDebug";

  let mut system = ActorSystem::new(SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  let (collector, events) = debug_collector(&mut system, "debugCollector");
  let subject = system.actor_of(echo_actor_props());
  assert!(stream.subscribe(Some(collector), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(subject.clone()), EventClass::of::<i32>()));
  system.run_until_idle();

  stream.start_unsubscriber();
  system.run_until_idle();
  events.lock().unwrap().clear();

  let (u2, u2_terminated) = named_termination_recorder(&mut system, "unsubscriber-2");
  assert!(!stream.init_unsubscriber(u2.clone()));
  system.run_until_idle();

  let observed = events.lock().unwrap().clone();
  assert_eq!(
    observed.len(),
    1,
    "init_unsubscriber after start_unsubscriber must emit exactly 1 loser Debug event and 0 watching events: {observed:?}",
  );
  let (source, class, message) = &observed[0];
  assert_eq!(source, "EventStream");
  assert_eq!(*class, 0);
  let prefix = format!(
    "not using unsubscriber {u2}, because already initialized with Actor[fraktor://{SYSTEM_NAME}/system/eventStreamUnsubscriber-",
  );
  let suffix = message
    .strip_prefix(&prefix)
    .and_then(|rest| rest.strip_suffix(']'))
    .unwrap_or_else(|| panic!("expected loser Debug starting with {prefix:?} and ending with ']', got {message:?}"));
  let (id_part, uid_part) =
    suffix.split_once('#').unwrap_or_else(|| panic!("expected `<id>#<uid>` after {prefix:?}, got {message:?}"));
  assert!(
    !id_part.is_empty()
      && id_part.bytes().all(|byte| byte.is_ascii_digit())
      && id_part.parse::<usize>().is_ok_and(|id| id >= 1)
      && uid_part.parse::<i32>().is_ok_and(|uid| uid != 0),
    "expected positive numeric unsubscriber id and non-zero uid after {prefix:?}, got {message:?}",
  );

  system.stop(&subject);
  system.run_until_idle();
  assert!(u2_terminated.lock().unwrap().is_empty());
  assert!(
    stream.subscribe(Some(subject), EventClass::of::<i32>()),
    "the default unsubscriber must remove the stopped subscriber",
  );
}
