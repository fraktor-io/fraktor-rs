// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed systems of [`TypedActorBundle`] on the threads of the standard library.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, StdLockFactory};
use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, dispatch::DispatcherPrerequisites};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_actor_typed::TypedActorBundle;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct Greet {
  whom: String,
  reply_to: ActorRef<String>,
}

fn greeter() -> Behavior<Greet> {
  Behaviors::receive_message(|greet: Greet| {
    greet.reply_to.tell(format!("Hello, {}!", greet.whom));
    Behaviors::same()
  })
}

/// A guardian that greets each name through a child, and stops on an empty name.
fn guardian(replies: mpsc::Sender<String>) -> Behavior<String> {
  Behaviors::setup(move |ctx| {
    let greeter = ctx.spawn(greeter(), "greeter");
    let replies = replies.clone();
    let printer = ctx.spawn(
      Behaviors::receive_message(move |reply: String| {
        replies.send(reply).expect("the test waits for the reply");
        Behaviors::same()
      }),
      "printer",
    );
    Behaviors::receive_message(move |whom: String| {
      if whom.is_empty() {
        return Behaviors::stopped();
      }
      greeter.tell(Greet { whom, reply_to: printer.clone() });
      Behaviors::same()
    })
  })
}

/// Drives `system` until `answer` has a value. The system actors run on threads
/// of their own, so one `run_until_idle` may return before they are done.
fn drive_until<T: Send + 'static, R>(system: &mut ActorSystem<T>, mut answer: impl FnMut() -> Option<R>) -> R {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let since = Instant::now();
  loop {
    system.run_until_idle();
    if let Some(value) = answer() {
      return value;
    }
    assert!(since.elapsed() < limit, "the system gives no answer within {limit:?}");
    thread::yield_now();
  }
}

#[test]
fn create_runs_the_guardian_and_ends_the_system_with_it() {
  let (replies, received) = mpsc::channel();
  let mut system = TypedActorBundle::create(guardian(replies), "typed-bundle");

  assert_eq!(system.name(), "typed-bundle");
  assert_eq!(system.path().to_string(), "fraktor://typed-bundle/user");
  assert!(
    system.settings().setup().get::<DispatcherPrerequisites>().is_some(),
    "the dispatchers get the signals and the locks of the standard library"
  );
  system.tell(String::from("fraktor"));
  assert_eq!(drive_until(&mut system, || received.try_recv().ok()), "Hello, fraktor!");
  assert!(!system.when_terminated().is_completed(), "the system runs as long as its guardian");

  system.tell(String::new());
  let terminated = system.when_terminated();
  drive_until(&mut system, || terminated.is_completed().then_some(()));
}

struct CountingLocks {
  made: Arc<AtomicUsize>,
}

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    self.made.fetch_add(1, Ordering::Relaxed);
    StdLockFactory.new_lock()
  }
}

#[test]
fn create_with_setup_keeps_the_prerequisites_of_the_caller() {
  let made = Arc::new(AtomicUsize::new(0));
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))
    .with_lock_factory(Arc::new(CountingLocks { made: Arc::clone(&made) }));
  let (replies, received) = mpsc::channel();
  let setup = ActorSystemSetup::empty().with_setup(prerequisites);
  let mut system = TypedActorBundle::create_with_setup(guardian(replies), "typed-bundle-setup", setup);

  assert!(made.load(Ordering::Relaxed) > 0, "the system takes the locks of the caller's factory");
  system.tell(String::from("setup"));
  assert_eq!(drive_until(&mut system, || received.try_recv().ok()), "Hello, setup!");
  system.close().expect("the system ends within its limit");
}

mod serialize_messages {
  use std::any::type_name;
  use std::cell::Cell;
  use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  };

  use fraktor_actor::adaptor::ChannelBoundary;
  use fraktor_actor_kernel::kernel::{
    actor::{logging::Error, setup::ActorSystemSetup, NoSerializationVerificationNeeded},
    event::EventClass,
    message::Message,
    serialization::{
      setup::{SerializationSetup, SerializerDetails},
      verification::SerializationCheckFailed,
      DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationSettings,
      Serializer, SerializerId,
    },
  };
  use fraktor_actor_typed_kernel::{
    actor_system::ActorSystem,
    behavior::Behaviors,
    receptionist::{Listing, ServiceKey},
  };

  #[derive(Debug, PartialEq)]
  struct Request(u8);

  struct Codec(Arc<AtomicUsize>);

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
      let request = message.downcast_ref::<Request>().expect("the application payload");
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok(vec![request.0])
    }

    fn deserialize_binary(
      &self,
      bytes: &[u8],
      manifest: Option<&SerializableType>,
      _cx: &mut DeserializeContext<'_>,
    ) -> Result<Message, SerializationError> {
      assert_eq!(manifest.map(SerializableType::name), Some("app.Request"));
      Ok(Message::new(Request(bytes[0] + 1)))
    }
  }

  fn settings() -> [SerializationSettings; 2] {
    let defaults = SerializationSettings::default().with_serialize_messages(true);
    [defaults.clone(), defaults.with_no_verification_prefixes(&[])]
  }

  fn receiver<T: Send + 'static>(setup: ActorSystemSetup) -> (ActorSystem<T>, mpsc::Receiver<T>) {
    let (sender, received) = mpsc::channel();
    let behavior = Behaviors::receive_message(move |message| {
      sender.send(message).unwrap();
      Behaviors::same()
    });
    let mut system = ActorSystem::with_setup(behavior, "TypedVerification", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();
    (system, received)
  }

  struct Local(Cell<u8>);

  impl NoSerializationVerificationNeeded for Local {}

  #[test]
  fn a_marked_send_only_message_keeps_its_exemption() {
    let serialization = SerializationSetup::new(|cx| {
      cx.types().register_no_verification::<Local>("app.Local");
      Vec::new()
    });
    let strict = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
    let (mut system, received) = receiver(ActorSystemSetup::empty().with_setup(strict).with_setup(serialization));
    system.tell(Local(Cell::new(7)));
    system.run_until_idle();
    assert_eq!(received.try_recv().unwrap().0.get(), 7);
  }

  #[test]
  fn an_erased_receptionist_listing_keeps_its_library_exemption() {
    let listing = Listing::new(&ServiceKey::<Request>::new("requests"), []);
    for settings in settings() {
      let (mut system, received) = receiver::<Listing>(ActorSystemSetup::empty().with_setup(settings));
      system.guardian().unsafe_upcast::<Listing>().tell(listing.clone());
      system.run_until_idle();
      assert_eq!(received.try_recv(), Ok(listing.clone()));
    }
  }

  #[test]
  fn unbound_typed_message_is_logged_and_never_delivered() {
    assert_unbound_rejected(|system| system.tell(Request(1)));
  }

  #[test]
  fn unbound_erased_message_is_logged_and_never_delivered() {
    assert_unbound_rejected(|system| system.guardian().unsafe_upcast::<Request>().tell(Request(1)));
  }

  fn assert_unbound_rejected(send: impl Fn(&ActorSystem<Request>)) {
    for settings in settings() {
      let (mut system, received) = receiver(ActorSystemSetup::empty().with_setup(settings));
      let (log, errors) = mpsc::channel();
      let listener = system.classic().downgrade().function_ref("errors", move |_, message| log.send(message).unwrap());
      system.classic().event_stream().subscribe(Some(listener), EventClass::of::<Error>());
      send(&system);
      system.run_until_idle();

      assert_eq!(received.try_iter().collect::<Vec<_>>(), Vec::<Request>::new());
      let logged: Vec<_> = errors.try_iter().collect();
      assert_eq!(logged.len(), 1);
      let cause = logged[0].downcast_ref::<Error>().unwrap().cause().unwrap();
      let failure = cause.downcast_ref::<SerializationCheckFailed>().unwrap();
      assert_eq!(failure.cause().kind(), SerializationErrorKind::NotSerializable);
      let name = type_name::<Request>();
      assert!(failure.to_string().contains(&format!("message of type {name} for testing")));
    }
  }

  fn send_with_codec(settings: SerializationSettings) -> (Vec<Request>, usize) {
    let writes = Arc::<AtomicUsize>::default();
    let counted = Arc::clone(&writes);
    let serialization = SerializationSetup::new(move |cx| {
      let request = cx.types().register::<Request>("app.Request");
      vec![SerializerDetails::new("app", Arc::new(Codec(Arc::clone(&counted))), vec![request])]
    });
    let (mut system, received) = receiver(ActorSystemSetup::empty().with_setup(settings).with_setup(serialization));
    system.tell(Request(1));
    system.guardian().unsafe_upcast::<Request>().tell(Request(3));
    system.run_until_idle();
    (received.try_iter().collect(), writes.load(Ordering::SeqCst))
  }

  #[test]
  fn typed_and_erased_sends_deliver_the_decoded_copy() {
    for settings in settings() {
      assert_eq!(send_with_codec(settings), (vec![Request(2), Request(4)], 2));
    }
  }

  #[test]
  fn disabled_verification_and_an_exempt_application_prefix_preserve_the_original() {
    let exempt =
      SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&["app."]);
    for settings in [SerializationSettings::default(), exempt] {
      assert_eq!(send_with_codec(settings), (vec![Request(1), Request(3)], 0));
    }
  }
}
