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

//! What `serialize-messages` leaves of a typed message (#3708).
//!
//! In Pekko every reader holds a reference to the one message, so the check of one send takes nothing
//! from the next reader (`actor/dungeon/Dispatch.scala:181-207`, commit
//! `9fbd2283b1cf701c90a1223bf621942c191db61f`). A typed message of fraktor lies in an envelope that
//! hands it out by value, and need not be `Clone`.

use std::any::{type_name, Any};
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::DeadLetter as ClassicDeadLetter,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext as ClassicContext, NoSerializationVerificationNeeded, Props as ClassicProps,
    UnhandledMessage as ClassicUnhandledMessage,
  },
  event::EventClass,
  message::Message,
  pattern::{StatusReply, StatusReplyAck},
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    verification::SerializationCheckFailed,
    DeserializeContext, SerializableType, SerializableTypes, SerializationError, SerializationErrorKind,
    SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  actor_system::ActorSystem,
  adapter::classic::ClassicActorRefOps,
  behavior::{
    poison_pill::{PoisonPill, PoisonPillInterceptor},
    Behaviors,
  },
  eventstream::{DeadLetter, UnhandledMessage},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// A message that nobody can copy.
#[derive(Debug, PartialEq)]
struct Request(u8);

/// A message that can be copied.
#[derive(Clone, Debug, PartialEq)]
struct Copied(u8);

const ORIGINAL: Request = Request(1);
const DECODED: Request = Request(2);

/// What the serializer makes of a message.
enum Answer {
  WriterFails,
  WriterPanics,
  ReaderFails,
  Reads(fn() -> Message),
  Keeps(Message),
  Borrows(Weak<Message>),
  /// Hands back the object that it was given, and forgets it.
  HandsBack(Mutex<Option<Message>>),
}

struct Codec(Answer);

impl Serializer for Codec {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9001)
  }

  fn class_name(&self) -> &str {
    "app.Codec"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    match self.0 {
      | Answer::WriterFails => Err(SerializationError::new(SerializationErrorKind::IllegalState, "the writer fails")),
      | Answer::WriterPanics => panic!("the writer panics"),
      | Answer::HandsBack(ref given) => {
        *given.lock().unwrap() = Some(message.clone());
        Ok(Vec::new())
      },
      | _ => Ok(Vec::new()),
    }
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    match &self.0 {
      | Answer::Reads(read) => Ok(read()),
      | Answer::Keeps(message) => Ok(message.clone()),
      | Answer::Borrows(message) => Ok((*message.upgrade().expect("the sender still holds the copy")).clone()),
      | Answer::HandsBack(given) => Ok(given.lock().unwrap().take().expect("the writer ran")),
      | _ => Err(SerializationError::new(SerializationErrorKind::IllegalState, "the reader fails")),
    }
  }
}

type Register = fn(&mut SerializableTypes) -> SerializableType;

fn verifying(answer: Answer, register: Register) -> ActorSystemSetup {
  let codec = Arc::new(Codec(answer));
  let serialization = SerializationSetup::new(move |cx| {
    let bound = register(cx.types());
    vec![SerializerDetails::new("app", Arc::clone(&codec) as Arc<dyn Serializer>, vec![bound])]
  });
  let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
  ActorSystemSetup::empty().with_setup(settings).with_setup(serialization)
}

fn of_requests(answer: Answer) -> ActorSystemSetup {
  verifying(answer, |types| types.register::<Request>("app.Request"))
}

struct Fixture<T: 'static> {
  system: ActorSystem<T>,
  received: mpsc::Receiver<T>,
  errors: mpsc::Receiver<Message>,
}

impl<T: Send + 'static> Fixture<T> {
  fn new(setup: ActorSystemSetup) -> Self {
    let (sender, received) = mpsc::channel();
    let guardian = Behaviors::receive_message(move |message| {
      sender.send(message).unwrap();
      Behaviors::same()
    });
    let mut system = ActorSystem::with_setup(guardian, "Payloads", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();
    let (log, errors) = mpsc::channel();
    let listener = system.classic().downgrade().function_ref("errors", move |_, message| drop(log.send(message)));
    system.classic().event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    Self { system, received, errors }
  }

  fn received(&mut self) -> Vec<T> {
    self.system.run_until_idle();
    self.received.try_iter().collect()
  }

  /// The failures of the sends to `receiver`.
  fn failures(&self, receiver: &ClassicActorRef) -> Vec<SerializationCheckFailed> {
    let failure = |event: Message| {
      let error = event.downcast_ref::<Error>().unwrap();
      let cause = error.cause().filter(|_| error.log_source() == receiver.path().to_string())?;
      (*cause).downcast_ref::<SerializationCheckFailed>().cloned()
    };
    self.errors.try_iter().filter_map(failure).collect()
  }
}

fn read_request(letter: &Message) -> Option<u8> {
  let letter = DeadLetter::from_classic(letter.downcast_ref::<ClassicDeadLetter>().unwrap().clone());
  letter.with_message(|request: &Request| request.0)
}

/// What two actors and a function that subscribe to a dead letter read of it, and why nothing
/// reached the first of them.
fn read_by_subscribers(answer: Answer, boxed: bool) -> ([Vec<Option<u8>>; 3], Vec<SerializationCheckFailed>) {
  let fixture = Fixture::<Request>::new(of_requests(answer));
  let (mut system, errors) = (fixture.system, fixture.errors);
  let subscriber = |system: &ActorSystem<Request>, name: &str| {
    let (sender, received) = mpsc::channel();
    let behavior = Behaviors::receive_message(move |letter: ClassicDeadLetter| {
      sender.send(read_request(&Message::new(letter))).unwrap();
      Behaviors::same()
    });
    (system.system_actor_of(behavior, name).unwrap().classic_ref().unwrap(), received)
  };
  let (first, first_read) = subscriber(&system, "first");
  let (second, second_read) = subscriber(&system, "second");
  let (sender, plain_read) = mpsc::channel();
  let read = move |letter: Message| sender.send(read_request(&letter)).unwrap_or_default();
  let plain = system.classic().downgrade().function_ref("plain", move |_, letter| read(letter));
  let topic = EventClass::of::<ClassicDeadLetter>();
  for listener in [first.clone(), second, plain] {
    system.classic().event_stream().subscribe(Some(listener), topic);
  }
  system.run_until_idle();
  if boxed {
    system.dead_letters::<Request>().unsafe_upcast::<Request>().tell(ORIGINAL);
  } else {
    system.dead_letters().tell(ORIGINAL);
  }
  system.run_until_idle();
  let read = [first_read, second_read, plain_read].map(|read| read.try_iter().collect());
  let (_, received) = mpsc::channel();
  (read, Fixture { system, received, errors }.failures(&first))
}

#[test]
fn each_subscriber_reads_the_typed_message_of_a_dead_letter() {
  for boxed in [false, true] {
    let (read, failures) = read_by_subscribers(Answer::Reads(|| Message::new(DECODED)), boxed);
    assert_eq!(read, [vec![Some(2)], vec![Some(2)], vec![Some(1)]], "boxed: {boxed}");
    assert!(failures.is_empty(), "{failures:?}");
  }
}

#[test]
fn a_failed_check_leaves_the_typed_message_to_the_next_reader() {
  for boxed in [false, true] {
    for (answer, kind) in [
      (Answer::WriterFails, SerializationErrorKind::IllegalState),
      (Answer::ReaderFails, SerializationErrorKind::IllegalState),
      (Answer::WriterPanics, SerializationErrorKind::Other),
    ] {
      let (read, failures) = read_by_subscribers(answer, boxed);
      assert_eq!(read, [vec![], vec![], vec![Some(1)]], "boxed: {boxed}, {kind:?}");
      let [failure] = failures.as_slice() else { panic!("one failure for one subscriber: {failures:?}") };
      assert_eq!(failure.cause().kind(), kind);
      assert_eq!(failure.message().downcast_ref::<Request>(), Some(&ORIGINAL));
    }
  }
}

#[test]
fn a_kept_message_that_can_be_cloned_reaches_the_actor() {
  let kept = Answer::Keeps(Message::new(Copied(2)));
  let setup = verifying(kept, |types| types.register_cloneable::<Copied>("app.Copied"));
  let mut fixture = Fixture::<Copied>::new(setup);
  fixture.system.tell(Copied(1));
  fixture.system.guardian().unsafe_upcast::<Copied>().tell(Copied(1));
  assert_eq!(fixture.received(), [Copied(2), Copied(2)]);
}

#[test]
fn an_erased_send_clones_the_kept_decoded_type() {
  let setup = verifying(Answer::Keeps(Message::new(Copied(2))), |types| {
    types.register_cloneable::<Copied>("app.Copied");
    types.register::<Request>("app.Request")
  });
  let mut fixture = Fixture::<Copied>::new(setup);
  fixture.system.guardian().unsafe_upcast::<Request>().tell(ORIGINAL);
  assert_eq!(fixture.received(), [Copied(2)]);
}

#[test]
fn an_erased_send_recovers_the_decoded_value_after_release() {
  let decoded = Arc::new(Message::new(DECODED));
  let setup = verifying(Answer::Borrows(Arc::downgrade(&decoded)), |types| types.register::<Copied>("app.Copied"));
  let mut fixture = Fixture::<Request>::new(setup);
  fixture.system.guardian().unsafe_upcast::<Copied>().tell(Copied(1));
  drop(decoded);
  assert_eq!(fixture.received(), [DECODED]);
}

#[test]
fn a_kept_poison_pill_reaches_the_signal_interceptor() {
  let setup = verifying(Answer::Keeps(Message::new(PoisonPill)), |types| types.register::<PoisonPill>("app.Pill"));
  let mut fixture = Fixture::<Request>::new(setup);
  let behavior = Behaviors::intercept(
    PoisonPillInterceptor::<Request>::new,
    Behaviors::receive_message(|_: Request| Behaviors::same()),
  );
  let target = fixture.system.system_actor_of(behavior, "target").unwrap();
  fixture.system.run_until_idle();
  let resolver = ActorRefResolver::get(&fixture.system);
  let pill = resolver.resolve_actor_ref::<PoisonPill>(&resolver.to_serialization_format(&target));
  assert_eq!(pill, target);
  pill.tell(PoisonPill);
  fixture.system.run_until_idle();
  assert!(target.classic_ref().unwrap().is_terminated(), "the interceptor must stop the actor");
}

/// The bytes of an acknowledgement do not tell its Rust type, so the serializer of remoting reads a
/// `StatusReply<Message>`. In Pekko both are one class (`StatusReply.scala:39,80`).
#[test]
fn a_copy_of_an_acknowledgement_reaches_the_actor() {
  let read = || Message::new(StatusReply::success(Message::new(StatusReplyAck)));
  let setup = verifying(Answer::Reads(read), |types| {
    types.register::<StatusReply>("app.StatusReply");
    types.register::<StatusReply<StatusReplyAck>>("app.StatusReply$Ack")
  });
  let mut fixture = Fixture::<StatusReply<StatusReplyAck>>::new(setup);
  fixture.system.tell(StatusReply::ack());
  let received = fixture.received();
  let failures = fixture.failures(&fixture.system.guardian().classic_ref().unwrap());
  assert!(failures.is_empty(), "{failures:?}");
  assert_eq!(received.iter().map(|reply| reply.get_value().ok()).collect::<Vec<_>>(), [Some(&StatusReplyAck)]);
}

#[test]
fn an_object_that_a_serializer_hands_back_reaches_the_actor() {
  let mut fixture = Fixture::<Request>::new(of_requests(Answer::HandsBack(Mutex::default())));
  fixture.system.tell(ORIGINAL);
  fixture.system.guardian().unsafe_upcast::<Request>().tell(ORIGINAL);
  assert_eq!(fixture.received(), [ORIGINAL, ORIGINAL]);
}

/// The actor takes its message by value, and nobody can copy this one.
#[test]
fn a_kept_message_that_cannot_be_cloned_is_unhandled_and_can_be_read() {
  let mut fixture = Fixture::<Request>::new(of_requests(Answer::Keeps(Message::new(DECODED))));
  let (sender, unhandled) = mpsc::channel();
  let read = move |event: Message| {
    let event = UnhandledMessage::from_classic(event.downcast_ref::<ClassicUnhandledMessage>().unwrap().clone());
    let has_box = event.with_message(|_: &Box<dyn Any + Send>| ()).is_some();
    sender.send((event.with_message(|request: &Request| request.0), has_box)).unwrap_or_default();
  };
  let listener = fixture.system.classic().downgrade().function_ref("unhandled", move |_, event| read(event));
  let topic = EventClass::of::<ClassicUnhandledMessage>();
  fixture.system.classic().event_stream().subscribe(Some(listener), topic);
  fixture.system.tell(ORIGINAL);
  fixture.system.guardian().unsafe_upcast::<Request>().tell(ORIGINAL);
  assert_eq!(fixture.received(), []);
  // No box can own what the serializer holds, so the second one has none to read either (#3738).
  assert_eq!(unhandled.try_iter().collect::<Vec<_>>(), [(Some(2), false), (Some(2), false)]);
}

/// What an actor that subscribes to the dead letters reads of a message that came in a box: the message
/// by its type, and the content of the box.
fn read_of_a_boxed_letter<T: Send + 'static>(
  setup: ActorSystemSetup,
  sent: T,
  number: fn(&T) -> u8,
) -> Vec<(Option<u8>, Option<Option<u8>>)> {
  let mut fixture = Fixture::<Request>::new(setup);
  let (sender, read) = mpsc::channel();
  let behavior = Behaviors::receive_message(move |letter: ClassicDeadLetter| {
    let letter = DeadLetter::from_classic(letter);
    let in_the_box = |boxed: &Box<dyn Any + Send>| boxed.downcast_ref::<T>().map(number);
    sender.send((letter.with_message(number), letter.with_message(in_the_box))).unwrap();
    Behaviors::same()
  });
  let subscriber = fixture.system.system_actor_of(behavior, "subscriber").unwrap().classic_ref().unwrap();
  let topic = EventClass::of::<ClassicDeadLetter>();
  fixture.system.classic().event_stream().subscribe(Some(subscriber), topic);
  fixture.system.run_until_idle();
  fixture.system.dead_letters::<T>().unsafe_upcast::<T>().tell(sent);
  fixture.system.run_until_idle();
  read.try_iter().collect()
}

/// A message that the serializer keeps can be read as the box it came in, as one that it lets go of can
/// (#3738). The content of that box is a clone. Without one the message can be read by its type only.
#[test]
fn a_kept_boxed_message_that_can_be_cloned_is_read_as_a_box_too() {
  for answer in [Answer::Reads(|| Message::new(Copied(2))), Answer::Keeps(Message::new(Copied(2)))] {
    let setup = verifying(answer, |types| types.register_cloneable::<Copied>("app.Copied"));
    assert_eq!(read_of_a_boxed_letter(setup, Copied(1), |copied| copied.0), [(Some(2), Some(Some(2)))]);
  }
  let number = |request: &Request| request.0;
  let let_go = of_requests(Answer::Reads(|| Message::new(DECODED)));
  assert_eq!(read_of_a_boxed_letter(let_go, ORIGINAL, number), [(Some(2), Some(Some(2)))]);
  let kept = of_requests(Answer::Keeps(Message::new(DECODED)));
  assert_eq!(read_of_a_boxed_letter(kept, ORIGINAL, number), [(Some(2), None)]);
}

/// The settings that exempt the messages of this test by the names of their types.
fn exempting_this_crate() -> ActorSystemSetup {
  let prefix = type_name::<Request>().strip_suffix("Request").unwrap();
  let settings = SerializationSettings::default().with_serialize_messages(true);
  ActorSystemSetup::empty().with_setup(settings.with_no_verification_prefixes(&[prefix]))
}

#[test]
fn a_boxed_message_keeps_the_name_that_exempts_it() {
  let mut fixture = Fixture::<Request>::new(exempting_this_crate());
  let boxed = fixture.system.guardian().unsafe_upcast::<Box<dyn Any + Send>>();
  boxed.tell_erased(ORIGINAL);
  assert_eq!(fixture.received(), [ORIGINAL]);
}

#[test]
fn a_narrowed_ref_keeps_the_erased_name_that_exempts_the_message() {
  let mut fixture = Fixture::<Request>::new(exempting_this_crate());
  let boxed = fixture.system.guardian().unsafe_upcast::<Box<dyn Any + Send>>();
  boxed.narrow::<Box<dyn Any + Send>>().tell_erased(ORIGINAL);
  assert_eq!(fixture.received(), [ORIGINAL]);
}

#[test]
fn a_refused_boxed_message_is_reported_by_its_own_name() {
  let settings = SerializationSettings::default().with_serialize_messages(true);
  let mut fixture = Fixture::<Request>::new(ActorSystemSetup::empty().with_setup(settings));
  let boxed = fixture.system.guardian().unsafe_upcast::<Box<dyn Any + Send>>();
  boxed.tell_erased(ORIGINAL);
  assert_eq!(fixture.received(), []);
  let failures = fixture.failures(&fixture.system.guardian().classic_ref().unwrap());
  let [failure] = failures.as_slice() else { panic!("one failure: {failures:?}") };
  let name = type_name::<Request>();
  assert!(failure.to_string().contains(&format!("message of type {name} for testing")), "{failure}");
}

/// The type of a message in a plain box is known, and its name is looked up.
#[test]
fn a_registered_message_in_a_plain_box_is_verified_by_its_registered_name() {
  let mut fixture = Fixture::<Request>::new(of_requests(Answer::Reads(|| Message::new(DECODED))));
  let boxed = fixture.system.guardian().unsafe_upcast::<Box<dyn Any + Send>>();
  boxed.tell(Box::new(ORIGINAL));
  assert_eq!(fixture.received(), [DECODED]);
}

#[test]
fn a_dead_letter_with_a_kept_message_reaches_each_subscriber() {
  let (read, failures) = read_by_subscribers(Answer::Keeps(Message::new(DECODED)), false);
  assert_eq!(read, [vec![Some(2)], vec![Some(2)], vec![Some(1)]]);
  assert!(failures.is_empty(), "{failures:?}");
}

#[test]
fn a_copy_of_another_type_leaves_the_original_in_the_failure() {
  let (read, failures) = read_by_subscribers(Answer::Reads(|| Message::new("another type")), false);
  assert_eq!(read, [vec![], vec![], vec![Some(1)]]);
  let [failure] = failures.as_slice() else { panic!("one failure: {failures:?}") };
  assert_eq!(failure.cause().kind(), SerializationErrorKind::ClassCast);
  assert_eq!(failure.message().downcast_ref::<Request>(), Some(&ORIGINAL));

  let mut fixture = Fixture::<Request>::new(of_requests(Answer::Reads(|| Message::new("another type"))));
  fixture.system.tell(ORIGINAL);
  assert_eq!(fixture.received(), []);
  let failures = fixture.failures(&fixture.system.guardian().classic_ref().unwrap());
  let [failure] = failures.as_slice() else { panic!("one failure: {failures:?}") };
  assert_eq!(failure.cause().kind(), SerializationErrorKind::ClassCast);
  assert_eq!(failure.message().downcast_ref::<Request>(), Some(&ORIGINAL));
}

#[test]
fn a_protocol_of_kernel_messages_receives_its_copy() {
  let register: Register = |types| {
    types.register::<Message>("app.Message");
    types.register::<Request>("app.Request")
  };
  let setup = verifying(Answer::Reads(|| Message::new(DECODED)), register);
  let mut fixture = Fixture::<Message>::new(setup);
  fixture.system.tell(Message::new(ORIGINAL));
  fixture.system.guardian().unsafe_upcast::<Message>().tell(Message::new(ORIGINAL));
  let received = fixture.received();
  let failures = fixture.failures(&fixture.system.guardian().classic_ref().unwrap());
  assert!(failures.is_empty(), "{failures:?}");
  let received: Vec<_> = received.iter().map(|message| message.downcast_ref::<Request>()).collect();
  assert_eq!(received, [Some(&DECODED), Some(&DECODED)]);
}

/// Asks for a `Request`. No serializer is asked about it.
#[derive(Clone)]
struct Ask(ActorRef<Request>);

impl NoSerializationVerificationNeeded for Ask {}

/// `FunctionRef` runs its function on the message as it was sent (`actor/ActorRef.scala:868-873`). An
/// adapter and the reference of an ask therefore own their message, although the serializer would keep
/// it and nobody can clone it.
#[test]
fn adapters_and_asks_receive_the_message_that_was_sent() {
  let setup = verifying(Answer::Keeps(Message::new(DECODED)), |types| {
    types.register_cloneable::<Copied>("app.Copied");
    types.register_no_verification::<Ask>("app.Ask").expect("the name is free");
    types.register::<Request>("app.Request")
  });
  let (sender, received) = mpsc::channel();
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  let guardian = Behaviors::setup(move |ctx| {
    let replier = ctx.spawn_anonymous(Behaviors::receive_message(|Ask(reply_to): Ask| {
      reply_to.tell(Request(3));
      Behaviors::same()
    }));
    ctx.message_adapter(|request: Request| Copied(request.0)).tell(Request(4));
    ctx.spawn_message_adapter(|request: Request| Copied(request.0)).tell(Request(5));
    ctx.ask(&replier, timeout, Ask, |reply| Copied(reply.map_or(0, |request: Request| request.0)));
    let sender = sender.clone();
    Behaviors::receive_message(move |Copied(number)| {
      sender.send(number).unwrap();
      Behaviors::same()
    })
  });
  let mut system = ActorSystem::with_setup(guardian, "Adapters", Arc::new(ChannelBoundary::new()), setup);
  system.run_until_idle();
  let mut numbers: Vec<_> = received.try_iter().collect();
  numbers.sort_unstable();
  assert_eq!(numbers, [3, 4, 5]);
}

/// Passes what it gets on to an address.
struct Relay(ClassicActorRef);

impl Actor for Relay {
  fn receive(&mut self, _context: &mut ClassicContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.tell(message, self.0.no_sender());
    Ok(())
  }
}

/// What an ask gets for the status reply `kept`, which a classic actor passes on after a serializer
/// kept it.
fn asked_through_a_relay(kept: StatusReply<Request>, erased: bool) -> String {
  let setup =
    verifying(Answer::Keeps(Message::new(kept)), |types| types.register::<StatusReply<Request>>("app.StatusReply"));
  let mut fixture = Fixture::<Request>::new(setup);
  let (sender, addresses) = mpsc::channel();
  let (told, outcomes) = mpsc::channel();
  let target = fixture.system.classic().downgrade().function_ref("target", |_, _| {});
  let target = target.to_typed::<ActorRef<StatusReply<Request>>>();
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  let asker = Behaviors::setup(move |ctx| {
    let (sender, told) = (sender.clone(), told.clone());
    let request = move |reply_to: ActorRef<StatusReply<Request>>| {
      sender.send(reply_to.classic_ref().unwrap()).unwrap();
      reply_to
    };
    ctx.ask_with_status(&target, timeout, request, move |reply: Result<Request, _>| {
      told.send(reply.map_or_else(|failure| failure.to_string(), |request| format!("{request:?}"))).unwrap();
    });
    Behaviors::receive_message(|()| Behaviors::same())
  });
  fixture.system.system_actor_of(asker, "asker").unwrap();
  fixture.system.run_until_idle();
  let address = addresses.try_recv().unwrap();
  let relay = ClassicProps::new(move || Relay(address.clone()));
  let relay = fixture.system.classic().downgrade().system_actor_of(relay, "relay").unwrap();
  let resolver = ActorRefResolver::get(&fixture.system);
  let path = resolver.to_serialization_format(&relay.to_typed::<StatusReply<Request>>());
  let relay = resolver.resolve_actor_ref::<StatusReply<Request>>(&path);
  let relay = if erased { relay.unsafe_upcast() } else { relay };
  relay.tell(StatusReply::success(ORIGINAL));
  fixture.system.run_until_idle();
  outcomes.try_recv().unwrap()
}

/// The error of a reply can be shared, and its value cannot (#3872).
#[test]
fn an_ask_gets_the_error_of_a_kept_reply_and_a_failure_for_a_kept_value() {
  for erased in [false, true] {
    let failed = asked_through_a_relay(StatusReply::error_message("boho"), erased);
    assert_eq!(failed, "boho", "erased: {erased}");
    let value = asked_through_a_relay(StatusReply::success(DECODED), erased);
    assert_eq!(value, "ask response payload is still shared and cannot be moved out by value", "erased: {erased}");
  }
}
