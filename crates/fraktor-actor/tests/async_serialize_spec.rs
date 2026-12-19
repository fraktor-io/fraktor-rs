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

//! Pekko v2.0.0 `serialization/AsyncSerializeSpec.scala`.

use std::{
  future::{poll_fn, ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Weak,
  },
  task::{Context, Poll, Wake, Waker},
  thread::{self, Thread},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  message::Message,
  serialization::{
    setup::SerializationSetup, AsyncDelegatingSerializer, AsyncSerializer, AsyncSerializerWithStringManifest,
    Serialization, SerializationError, SerializationErrorKind, SerializationExtension, SerializationSettings,
    SerializerId,
  },
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit_extension::TestKitSettings};

const TEST_ASYNC_SERIALIZER: &str = "org.apache.pekko.serialization.AsyncSerializeSpec$TestAsyncSerializer";
const MESSAGE1: &str = "org.apache.pekko.serialization.AsyncSerializeSpec$Message1";
const MESSAGE2: &str = "org.apache.pekko.serialization.AsyncSerializeSpec$Message2";
const SYNC_WARNING: &str = "Async serializer called synchronously";

#[derive(Debug, PartialEq)]
struct Message1(String);

#[derive(Debug, PartialEq)]
struct Message2(String);

struct TestAsyncSerializer;

impl AsyncSerializer for TestAsyncSerializer {
  fn to_binary_async(
    &self,
    message: &Message,
  ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SerializationError>> + Send>> {
    let bytes = if let Some(Message1(text)) = message.downcast_ref::<Message1>() {
      Ok(text.clone().into_bytes())
    } else if let Some(Message2(text)) = message.downcast_ref::<Message2>() {
      Ok(text.clone().into_bytes())
    } else {
      Err(unknown(format!("Unknown type {}", message.payload_type_name())))
    };
    Box::pin(ready(bytes))
  }

  fn deserialize_binary_async(
    &self,
    bytes: Vec<u8>,
    manifest: String,
  ) -> Pin<Box<dyn Future<Output = Result<Message, SerializationError>> + Send>> {
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let message = match manifest.as_str() {
      | "1" => Ok(Message::new(Message1(text))),
      | "2" => Ok(Message::new(Message2(text))),
      | _ => Err(unknown(format!("Unknown manifest {manifest}"))),
    };
    Box::pin(ready(message))
  }
}

impl AsyncSerializerWithStringManifest for TestAsyncSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9000)
  }

  fn class_name(&self) -> &str {
    TEST_ASYNC_SERIALIZER
  }

  fn manifest(&self, message: &Message) -> String {
    if message.downcast_ref::<Message1>().is_some() {
      String::from("1")
    } else if message.downcast_ref::<Message2>().is_some() {
      String::from("2")
    } else {
      panic!("Unknown type {}", message.payload_type_name())
    }
  }
}

fn unknown(message: String) -> SerializationError {
  SerializationError::new(SerializationErrorKind::IllegalArgument, message)
}

// The original's `serializers` and `serialization-bindings` for `async`. The
// `asyncCS` entries belong to the Java API case, which is not built.
fn setup() -> ActorSystemSetup {
  let serializers = SerializationSetup::new(|cx| {
    cx.types().register::<Message1>(MESSAGE1);
    cx.types().register::<Message2>(MESSAGE2);
    Vec::new()
  })
  .with_named_factory(TEST_ASYNC_SERIALIZER, |cx| {
    Arc::new(AsyncDelegatingSerializer::new(cx.system(), TestAsyncSerializer))
  });
  let config = SerializationSettings::default()
    .with_serializer("async", TEST_ASYNC_SERIALIZER)
    .with_binding(MESSAGE1, "async")
    .with_binding(MESSAGE2, "async");
  ActorSystemSetup::empty().with_setup(config).with_setup(serializers)
}

fn start() -> ActorSystem {
  ActorSystem::with_setup("AsyncSerializeSpec", Arc::new(ChannelBoundary::new()), setup())
}

fn extension(system: &ActorSystem) -> Arc<Serialization> {
  system.extension(&SerializationExtension).expect("the library extension is loaded at startup")
}

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

// ScalaFutures' `futureValue`: waits at most `patience` for the future.
fn future_value<T>(mut future: Pin<Box<dyn Future<Output = T> + Send>>, patience: Duration) -> T {
  let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
  let mut context = Context::from_waker(&waker);
  let deadline = Instant::now() + patience;
  loop {
    if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
      return value;
    }
    let now = Instant::now();
    assert!(now < deadline, "the future did not complete within {patience:?}");
    thread::park_timeout(deadline - now);
  }
}

// Original L114: "find async serializers".
#[test]
fn find_async_serializers() {
  let system = start();
  let patience = TestKitSettings::from_system(&system).dilated(Duration::from_secs(3));
  let ser = extension(&system);
  let o1 = Message::new(Message1(String::from("to async")));
  let serializer = ser.find_serializer_for(&o1).unwrap();
  assert_eq!(serializer.class_name(), TEST_ASYNC_SERIALIZER);
  let manifest = serializer.as_string_manifest().expect("a string-manifest serializer").manifest(&o1);
  let async_serializer = serializer.as_async().expect("an async serializer");
  let binary = future_value(async_serializer.to_binary_async(&o1), patience).unwrap();
  let back = future_value(async_serializer.deserialize_binary_async(binary, manifest), patience).unwrap();
  assert_eq!(back.downcast_ref::<Message1>(), o1.downcast_ref::<Message1>());
}

// Original L124: "logs warning if sync methods called".
#[test]
fn logs_warning_if_sync_methods_called() {
  let mut spec = FraktorSpec::with_setup("AsyncSerializeSpec", setup());
  let ser = extension(spec.system());
  spec.intercept(&EventFilter::warning().start(SYNC_WARNING).with_occurrences(1), |_| {
    ser.serialize(&Message::new(Message1(String::from("to async")))).unwrap();
  });
  spec.terminate();
}

// The alternative to the not-built Java API case (original L130): the
// synchronous round trip through the Rust future type warns once per call
// and returns an equal message.
#[test]
fn sync_round_trip_through_the_async_operations_warns_once_per_call() {
  let mut spec = FraktorSpec::with_setup("AsyncSerializeSpec", setup());
  let ser = extension(spec.system());
  let msg2 = Message::new(Message2(String::from("to async")));
  let serializer = ser.find_serializer_for(&msg2).unwrap();
  let manifest = serializer.as_string_manifest().expect("a string-manifest serializer").manifest(&msg2);
  spec.intercept(&EventFilter::warning().start(SYNC_WARNING).with_occurrences(2), |_| {
    let binary = ser.serialize(&msg2).unwrap();
    let back = ser.deserialize(&binary, serializer.identifier(), &manifest).unwrap();
    assert_eq!(back.downcast_ref::<Message2>(), msg2.downcast_ref::<Message2>());
  });
  spec.terminate();
}

// The serializer holds the event stream weakly, so it keeps neither its
// system nor the extension alive, and still answers after they are gone.
#[test]
fn the_serializer_does_not_keep_its_system_alive() {
  let mut system = start();
  let ser = extension(&system);
  let message = Message::new(Message1(String::from("to async")));
  let serializer = ser.find_serializer_for(&message).unwrap();
  let released: Weak<Serialization> = Arc::downgrade(&ser);
  drop(ser);
  drop(system.terminate());
  system.run_until_idle();
  drop(system);
  assert!(released.upgrade().is_none());
  assert_eq!(serializer.to_binary(&message).unwrap(), b"to async");
}

fn payload(message: &Message) -> Option<(&'static str, &str)> {
  if let Some(Message1(text)) = message.downcast_ref::<Message1>() {
    Some(("1", text))
  } else {
    message.downcast_ref::<Message2>().map(|Message2(text)| ("2", text.as_str()))
  }
}

// Every payload of both bound message types round-trips through the async
// operations and through the synchronous calls, with the serializer's own
// identifier, name and manifest.
#[test]
fn async_and_sync_operations_round_trip_every_payload() {
  let system = start();
  let patience = TestKitSettings::from_system(&system).dilated(Duration::from_secs(3));
  let ser = extension(&system);
  let long = "x".repeat(1024);
  for text in ["", "to async", "非同期", "\u{0}\u{7f}", long.as_str()] {
    for message in [Message::new(Message1(String::from(text))), Message::new(Message2(String::from(text)))] {
      let serializer = ser.find_serializer_for(&message).unwrap();
      assert_eq!(serializer.identifier(), SerializerId::new(9000));
      assert_eq!(serializer.class_name(), TEST_ASYNC_SERIALIZER);
      let manifest = serializer.as_string_manifest().expect("a string-manifest serializer").manifest(&message);
      assert_eq!(Some(manifest.as_str()), payload(&message).map(|(manifest, _)| manifest));
      let async_serializer = serializer.as_async().expect("an async serializer");
      let binary = future_value(async_serializer.to_binary_async(&message), patience).unwrap();
      assert_eq!(binary, text.as_bytes());
      let back = future_value(async_serializer.deserialize_binary_async(binary, manifest.clone()), patience).unwrap();
      assert_eq!(payload(&back), payload(&message));
      let sync_back = ser.deserialize(&ser.serialize(&message).unwrap(), serializer.identifier(), &manifest).unwrap();
      assert_eq!(payload(&sync_back), payload(&message));
    }
  }
}

// AsyncSerializer.scala:52-70 waits for the future on both synchronous paths.
const GATED_SERIALIZER: &str = "example.GatedAsyncSerializer";
const GATED_ID: SerializerId = SerializerId::new(9001);

#[derive(Clone)]
struct GatedAsyncSerializer {
  polled: mpsc::Sender<Waker>,
  released: Arc<AtomicBool>,
}

impl GatedAsyncSerializer {
  fn after_release<T: Send + 'static>(&self, result: T) -> Pin<Box<dyn Future<Output = T> + Send>> {
    let gate = self.clone();
    Box::pin(async move {
      poll_fn(|cx| {
        if gate.released.load(Ordering::Acquire) {
          Poll::Ready(())
        } else {
          gate.polled.send(cx.waker().clone()).expect("the test awaits the pending poll");
          Poll::Pending
        }
      })
      .await;
      result
    })
  }
}

impl AsyncSerializer for GatedAsyncSerializer {
  fn to_binary_async(
    &self,
    _message: &Message,
  ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SerializationError>> + Send>> {
    self.after_release(Ok(b"late".to_vec()))
  }

  fn deserialize_binary_async(
    &self,
    _bytes: Vec<u8>,
    _manifest: String,
  ) -> Pin<Box<dyn Future<Output = Result<Message, SerializationError>> + Send>> {
    self.after_release(Err(unknown(String::from("late failure"))))
  }
}

impl AsyncSerializerWithStringManifest for GatedAsyncSerializer {
  fn identifier(&self) -> SerializerId {
    GATED_ID
  }

  fn class_name(&self) -> &str {
    GATED_SERIALIZER
  }

  fn manifest(&self, _message: &Message) -> String {
    String::from("1")
  }
}

fn gated_system(serializer: GatedAsyncSerializer) -> ActorSystem {
  let serializers = SerializationSetup::new(|cx| {
    cx.types().register::<Message1>(MESSAGE1);
    Vec::new()
  })
  .with_named_factory(GATED_SERIALIZER, move |cx| {
    Arc::new(AsyncDelegatingSerializer::new(cx.system(), serializer.clone()))
  });
  let config =
    SerializationSettings::default().with_serializer("gated", GATED_SERIALIZER).with_binding(MESSAGE1, "gated");
  let setup = ActorSystemSetup::empty().with_setup(config).with_setup(serializers);
  ActorSystem::with_setup("AsyncSerializeSpecGated", Arc::new(ChannelBoundary::new()), setup)
}

fn through_pending_future<T: Send + 'static>(call: impl FnOnce(&Serialization) -> T + Send + 'static) -> T {
  let (polled, pending) = mpsc::channel();
  let released = Arc::new(AtomicBool::new(false));
  let system = gated_system(GatedAsyncSerializer { polled, released: Arc::clone(&released) });
  let settings = TestKitSettings::from_system(&system);
  let limit = settings.dilated(Duration::from_secs(5));
  let serializer = extension(&system);
  let (finished, result) = mpsc::channel();
  let caller = thread::spawn(move || finished.send(call(&serializer)).expect("the test awaits the result"));

  let waker = pending.recv_timeout(limit).expect("the synchronous call polls its future");
  let hold = settings.dilated(Duration::from_millis(200));
  assert!(
    matches!(result.recv_timeout(hold), Err(mpsc::RecvTimeoutError::Timeout)),
    "the synchronous call returned while its future was pending"
  );
  released.store(true, Ordering::Release);
  waker.wake();
  let outcome = result.recv_timeout(limit).expect("the synchronous call finishes after the wake");
  caller.join().expect("the caller does not panic");
  outcome
}

#[test]
fn a_sync_call_waits_for_a_pending_future_and_returns_its_value() {
  let result = through_pending_future(|ser| ser.serialize(&Message::new(Message1(String::from("gated")))));
  assert_eq!(result.expect("the completed value"), b"late");
}

#[test]
fn a_sync_call_waits_for_a_pending_future_and_returns_its_failure() {
  let result = through_pending_future(|ser| ser.deserialize(b"gated", GATED_ID, "1"));
  assert_eq!(result.expect_err("the completed failure"), unknown(String::from("late failure")));
}
