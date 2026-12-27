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

use core::any::Any;
use core::fmt::Debug;
use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, Info, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, DeadLetterSuppression, SuppressedDeadLetter},
  fsm::{Fsm, FsmState, FsmView},
  Actor, ActorContext, Kill, PoisonPill, Props, Terminated,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn no_message_window() -> Duration {
  Duration::from_millis(100)
}

fn subscribe(spec: &FraktorSpec, probe: &TestProbe, class: EventClass) {
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), class);
}

struct RecordingActor {
  received: Arc<Mutex<Vec<String>>>,
}

impl Actor for RecordingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push((*text).to_string());
      let sender = context.sender();
      sender.tell(*text, context.self_ref());
    } else {
      self.received.lock().unwrap().push(message.payload_type_name().to_string());
    };
    Ok(())
  }
}

fn spawn_stopped_actor(spec: &mut FraktorSpec, sender: &ActorRef) -> ActorRef {
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, sender.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);
  dead_actor
}

#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<String>>,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().unwrap().push(event.message().expect("the event carries a message").to_string());
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[derive(Clone, Default)]
struct ManualClock {
  nanos: Arc<AtomicU64>,
}

impl ManualClock {
  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

#[test]
fn poison_pill_stops_live_actor_without_delivering_to_receive_and_notifies_watcher() {
  let mut spec = FraktorSpec::new("PoisonPillStopsLiveActor");
  let received = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&received);
  let actor = spec.system_mut().actor_of(Props::new(move || RecordingActor { received: Arc::clone(&recorded) }));

  spec.test_kit_mut().watch(&actor);
  actor.tell(PoisonPill, spec.test_actor());

  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &actor);
  assert!(spec.system().is_actor_terminated(&actor));
  assert!(received.lock().unwrap().is_empty(), "PoisonPill must not reach receive");

  spec.terminate();
}

#[test]
fn string_literal_poison_pill_is_delivered_as_normal_message_and_does_not_stop_actor() {
  let mut spec = FraktorSpec::new("StringPoisonPillIsNormalMessage");
  let received = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&received);
  let actor = spec.system_mut().actor_of(Props::new(move || RecordingActor { received: Arc::clone(&recorded) }));

  let mut watcher = TestProbe::new(spec.system_mut());
  watcher.watch(&actor);

  actor.tell("PoisonPill", spec.test_actor());
  let reply: &'static str = spec.expect_msg_type();
  assert_eq!(reply, "PoisonPill");
  assert!(!spec.system().is_actor_terminated(&actor));
  watcher.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  actor.tell("ping", spec.test_actor());
  let ping_reply: &'static str = spec.expect_msg_type();
  assert_eq!(ping_reply, "ping");
  assert_eq!(*received.lock().unwrap(), vec!["PoisonPill".to_string(), "ping".to_string()]);

  spec.terminate();
}

#[test]
fn poison_pill_to_stopped_actor_dead_letters_and_unresolved_selection_is_suppressed() {
  let mut spec = FraktorSpec::new("PoisonPillSuppressedDeadLetter");
  let test_actor = spec.test_actor();
  let dead_letters = spec.system().dead_letters();
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());
  let mut info_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &info_listener, EventClass::of::<Info>());

  dead_actor.tell(PoisonPill, test_actor.clone());
  let stopped_suppressed: SuppressedDeadLetter = suppressed_listener.expect_msg_type();
  assert_eq!(stopped_suppressed.message().downcast_ref::<PoisonPill>(), Some(&PoisonPill));
  assert_eq!(stopped_suppressed.sender(), &test_actor);
  assert_eq!(stopped_suppressed.recipient(), &dead_letters);

  dead_letters.tell(PoisonPill, test_actor.clone());
  let direct_suppressed: SuppressedDeadLetter = suppressed_listener.expect_msg_type();
  assert_eq!(direct_suppressed.message().downcast_ref::<PoisonPill>(), Some(&PoisonPill));
  assert_eq!(direct_suppressed.sender(), &test_actor);
  assert_eq!(direct_suppressed.recipient(), &dead_letters);

  let selection = spec.system().actor_selection(&dead_actor.path());
  selection.tell(PoisonPill, test_actor.clone());
  let selection_suppressed: SuppressedDeadLetter = suppressed_listener.expect_msg_type();
  assert_eq!(selection_suppressed.message().downcast_ref::<PoisonPill>(), Some(&PoisonPill));
  assert_eq!(selection_suppressed.sender(), &test_actor);

  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  info_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}

#[test]
fn string_literal_poison_pill_to_stopped_actor_dead_letters_and_unresolved_selection_is_dead_letter() {
  let mut spec = FraktorSpec::new("StringPoisonPillDeadLetter");
  let test_actor = spec.test_actor();
  let dead_letters = spec.system().dead_letters();
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());
  let mut info_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &info_listener, EventClass::of::<Info>());

  dead_actor.tell("PoisonPill", test_actor.clone());
  let stopped_dead: DeadLetter = dead_listener.expect_msg_type();
  assert_eq!(stopped_dead.message().downcast_ref::<&'static str>(), Some(&"PoisonPill"));
  assert_eq!(stopped_dead.sender(), &test_actor);
  assert_eq!(stopped_dead.recipient(), &dead_actor);

  let info: Info = info_listener.expect_msg_type();
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(info.marker_name(), Some("pekkoDeadLetter"));

  dead_letters.tell("PoisonPill", test_actor.clone());
  let direct_dead: DeadLetter = dead_listener.expect_msg_type();
  assert_eq!(direct_dead.message().downcast_ref::<&'static str>(), Some(&"PoisonPill"));
  assert_eq!(direct_dead.sender(), &test_actor);
  assert_eq!(direct_dead.recipient(), &dead_letters);

  let selection = spec.system().actor_selection(&dead_actor.path());
  selection.tell("PoisonPill", test_actor.clone());
  let selection_dead: DeadLetter = dead_listener.expect_msg_type();
  assert_eq!(selection_dead.message().downcast_ref::<&'static str>(), Some(&"PoisonPill"));
  assert_eq!(selection_dead.sender(), &test_actor);
  assert_eq!(selection_dead.recipient().path(), dead_actor.path());

  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}

fn guardian_path(system_name: &str, segments: &[&str]) -> ActorPath {
  let mut path = ActorPath::from_string(&format!("fraktor://{system_name}")).expect("the root path parses");
  for segment in segments {
    path = path.with_child(segment);
  }
  path
}

#[test]
fn guardian_stops_on_poison_pill_and_ignores_string_literal() {
  for segments in [&["user"][..], &["system"][..], &[][..]] {
    let errors = Arc::new(ErrorSink::default());
    let mut system = ActorSystem::new("GuardianPoisonPill", Arc::new(ChannelBoundary::new()));
    system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
    let child = system.actor_of(echo_actor_props());
    system.run_until_idle();

    let path = guardian_path("GuardianPoisonPill", segments);
    system.actor_selection(&path).tell(PoisonPill, system.dead_letters());
    system.run_until_idle();

    assert!(system.is_terminated(), "PoisonPill to {path} must terminate the system");
    assert!(system.is_actor_terminated(&child));
    assert!(errors.errors.lock().unwrap().is_empty(), "PoisonPill to {path} must not log Error");
  }

  let errors = Arc::new(ErrorSink::default());
  let mut system = ActorSystem::new("GuardianStringNoStop", Arc::new(ChannelBoundary::new()));
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let child = system.actor_of(echo_actor_props());
  system.run_until_idle();

  let user_path = guardian_path("GuardianStringNoStop", &["user"]);
  system.actor_selection(&user_path).tell("PoisonPill", system.dead_letters());
  system.run_until_idle();

  assert!(!system.is_terminated(), "string \"PoisonPill\" to /user must not stop the guardian");
  assert!(!system.is_actor_terminated(&child));
  system.terminate();
  system.run_until_idle();

  let errors = Arc::new(ErrorSink::default());
  let mut system = ActorSystem::new("GuardianStoppingSuppressed", Arc::new(ChannelBoundary::new()));
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let _child = system.actor_of(echo_actor_props());
  system.run_until_idle();

  let suppressed: Arc<Mutex<Vec<SuppressedDeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&suppressed);
  let listener = system.function_ref("suppressed-guardian-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<SuppressedDeadLetter>() {
      recorded.lock().unwrap().push(event.clone());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());

  let user_path = guardian_path("GuardianStoppingSuppressed", &["user"]);
  system.actor_selection(&user_path).tell(Kill, system.dead_letters());
  assert!(system.run_one());
  assert!(!system.is_terminated());
  system.actor_selection(&user_path).tell(PoisonPill, system.dead_letters());
  assert!(system.run_one());
  system.run_until_idle();

  assert!(system.is_terminated());
  let pills: Vec<SuppressedDeadLetter> = suppressed
    .lock()
    .unwrap()
    .iter()
    .filter(|event| event.message().downcast_ref::<PoisonPill>() == Some(&PoisonPill))
    .cloned()
    .collect();
  assert_eq!(pills.len(), 1, "PoisonPill to stopping /user must publish SuppressedDeadLetter once");
}

fn timer_fsm(context: &mut ActorContext<'_>, received: Arc<Mutex<Vec<String>>>) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, ());
  fsm.when(1, move |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &()| {
    if let Some(text) = event.downcast_ref::<&'static str>() {
      received.lock().unwrap().push((*text).to_string());
      match *text {
        | "arm-pill-zero" => view.start_single_timer("t", Message::new(PoisonPill), Duration::ZERO)?,
        | "arm-pill-delay" => view.start_single_timer("t", Message::new(PoisonPill), Duration::from_millis(100))?,
        | "arm-str-zero" => view.start_single_timer("t", Message::new("PoisonPill"), Duration::ZERO)?,
        | "arm-str-delay" => view.start_single_timer("t", Message::new("PoisonPill"), Duration::from_millis(100))?,
        | _ => {},
      }
    }
    Ok(Some(FsmState::stay()))
  });
  fsm
}

#[test]
fn fsm_timer_unwraps_poison_pill_and_delivers_string_literal_to_handler() {
  let clock = ManualClock::default();
  let mut system = ActorSystem::with_setup(
    "FsmPoisonPillTimers",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone()))),
  );
  let no_sender = system.dead_letters();

  let zero_log = Arc::new(Mutex::new(Vec::new()));
  let zero_rec = Arc::clone(&zero_log);
  let zero_fsm = system.actor_of(Props::with_context(move |context| timer_fsm(context, Arc::clone(&zero_rec))));
  system.run_until_idle();
  zero_fsm.tell("arm-pill-zero", no_sender.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&zero_fsm), "zero-delay PoisonPill timer must stop FSM");
  assert_eq!(*zero_log.lock().unwrap(), vec!["arm-pill-zero".to_string()]);

  let delayed_log = Arc::new(Mutex::new(Vec::new()));
  let delayed_rec = Arc::clone(&delayed_log);
  let delayed_fsm = system.actor_of(Props::with_context(move |context| timer_fsm(context, Arc::clone(&delayed_rec))));
  system.run_until_idle();
  delayed_fsm.tell("arm-pill-delay", no_sender.clone());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&delayed_fsm));
  clock.advance(Duration::from_millis(100));
  system.run_until_idle();
  assert!(system.is_actor_terminated(&delayed_fsm), "delayed PoisonPill timer must stop FSM");
  assert_eq!(*delayed_log.lock().unwrap(), vec!["arm-pill-delay".to_string()]);

  let str_log = Arc::new(Mutex::new(Vec::new()));
  let str_rec = Arc::clone(&str_log);
  let str_fsm = system.actor_of(Props::with_context(move |context| timer_fsm(context, Arc::clone(&str_rec))));
  system.run_until_idle();
  str_fsm.tell("arm-str-zero", no_sender.clone());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&str_fsm), "zero-delay string \"PoisonPill\" timer must not stop FSM");
  assert_eq!(*str_log.lock().unwrap(), vec!["arm-str-zero".to_string(), "PoisonPill".to_string()]);

  str_fsm.tell("arm-str-delay", no_sender);
  system.run_until_idle();
  clock.advance(Duration::from_millis(100));
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&str_fsm), "delayed string \"PoisonPill\" timer must not stop FSM");
  assert_eq!(
    *str_log.lock().unwrap(),
    vec!["arm-str-zero".to_string(), "PoisonPill".to_string(), "arm-str-delay".to_string(), "PoisonPill".to_string(),]
  );

  system.terminate();
  system.run_until_idle();
}

#[test]
fn poison_pill_satisfies_trait_bounds() {
  fn assert_bounds<T: DeadLetterSuppression + Copy + Clone + Debug + PartialEq + Eq>() {}
  fn clone_value<T: Clone>(value: &T) -> T {
    value.clone()
  }

  assert_bounds::<PoisonPill>();
  let pill = PoisonPill;
  let copied = pill;
  let cloned = clone_value(&pill);
  assert_eq!(pill, copied);
  assert_eq!(pill, cloned);
  assert_eq!(format!("{pill:?}"), "PoisonPill");
}
