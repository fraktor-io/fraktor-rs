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

//! The synchronous calls of a string-manifest async serializer.

use alloc::{borrow::Cow, boxed::Box, format, string::String, vec::Vec};
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
#[cfg(feature = "blocking-api")]
use core::{hint::spin_loop, time::Duration};

#[cfg(feature = "blocking-api")]
use fraktor_actor_port::execution_host;

#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::{SignalWaker, WaitDeadline};
#[cfg(feature = "blocking-api")]
use crate::kernel::sync::Arc;
use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogClass, LogLevel, LogPublisher},
  },
  message::Message,
};

#[cfg(not(feature = "blocking-api"))]
use super::SerializationErrorKind;
use super::{
  AsyncSerializer, AsyncSerializerWithStringManifest, DeserializeContext, SerializableType, SerializationError,
  Serializer, SerializerId, SerializerWithStringManifest,
};

/// The simple name of Pekko's class, which its log source carries.
const LOG_SOURCE: &str = "AsyncSerializerWithStringManifest";

/// The class the warnings carry, which is not an actor's.
const LOG_CLASS: LogClass = LogClass::new(0);

const TO_BINARY_WARNING: &str =
  "Async serializer called synchronously. This will block. Async serializers should only \
                                 be used for pekko persistence plugins that support them. Class: {}";

const FROM_BINARY_WARNING: &str = "Async serializer called synchronously. This will block. Async serializers should \
                                   only be used for Pekko persistence plugins that support them. Manifest: [{}]";

#[cfg(not(feature = "blocking-api"))]
const NOT_COMPLETED: &str = "Async serializer called synchronously in a build without blocking waits (the kernel's \
                             blocking-api feature), and its future has not completed";

type SerializationFuture<T> = Pin<Box<dyn Future<Output = Result<T, SerializationError>> + Send>>;

/// A serializer whose synchronous calls delegate to the async operations of
/// `S` and wait for them, as Pekko's `AsyncSerializerWithStringManifest` does.
///
/// Each synchronous call publishes one warning on the system's event stream
/// first. With the kernel's `blocking-api` feature the call then waits for the
/// future without a limit, as Pekko's `Await.result(..., Duration.Inf)` does.
/// Without it the call polls the future once and fails with
/// [`IllegalState`](super::SerializationErrorKind::IllegalState) when the
/// future has not completed, dropping it: the build has no way to block the
/// caller (`docs/pekko-differences/1759-async-serializer-no-blocking-wait.yaml`).
pub struct AsyncDelegatingSerializer<S> {
  serializer: S,
  log: LogPublisher,
}

impl<S: AsyncSerializerWithStringManifest> AsyncDelegatingSerializer<S> {
  /// Wraps `serializer`, logging its warnings on `system`'s event stream.
  ///
  /// Mirrors the `ExtendedActorSystem` that Pekko's constructor takes for its
  /// `Logging(system, classOf[AsyncSerializerWithStringManifest])`. The
  /// serializer keeps no reference that keeps the system alive.
  pub fn new(system: &ActorSystem, serializer: S) -> Self {
    let guardian = system.guardian();
    let path = guardian.path();
    let protocol = path.root().address().protocol();
    let source = format!("{LOG_SOURCE}({protocol}://{})", system.name());
    Self { serializer, log: LogPublisher::new(&system.event_stream(), &source, LOG_CLASS) }
  }

  #[cfg(feature = "blocking-api")]
  fn wait_for<T>(mut future: SerializationFuture<T>) -> Result<T, SerializationError> {
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    let mut context = Context::from_waker(&waker);
    loop {
      if let Poll::Ready(result) = future.as_mut().poll(&mut context) {
        return result;
      }
      // The signal keeps a wake that comes between the poll and the sleep.
      match &sleeper {
        | Some(sleeper) => WaitDeadline::Unbounded.pause(Some(sleeper.signal()), Duration::MAX),
        | None => spin_loop(),
      }
    }
  }

  #[cfg(not(feature = "blocking-api"))]
  fn wait_for<T>(mut future: SerializationFuture<T>) -> Result<T, SerializationError> {
    match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
      | Poll::Ready(result) => result,
      | Poll::Pending => Err(SerializationError::new(SerializationErrorKind::IllegalState, NOT_COMPLETED)),
    }
  }
}

impl<S: AsyncSerializerWithStringManifest> Serializer for AsyncDelegatingSerializer<S> {
  fn identifier(&self) -> SerializerId {
    self.serializer.identifier()
  }

  fn class_name(&self) -> &str {
    self.serializer.class_name()
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    self.log.log(LogLevel::Warning, TO_BINARY_WARNING, &[message.payload_type_name()]);
    Self::wait_for(self.serializer.to_binary_async(message))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.deserialize_binary_with_manifest(bytes, manifest.map_or("", |ty| ty.name()), cx)
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }

  fn as_async(&self) -> Option<&dyn AsyncSerializer> {
    Some(&self.serializer)
  }
}

impl<S: AsyncSerializerWithStringManifest> SerializerWithStringManifest for AsyncDelegatingSerializer<S> {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    self.serializer.manifest(message)
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.log.log(LogLevel::Warning, FROM_BINARY_WARNING, &[manifest]);
    Self::wait_for(self.serializer.deserialize_binary_async(bytes.to_vec(), String::from(manifest)))
  }
}
