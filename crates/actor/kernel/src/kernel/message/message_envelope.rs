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

//! A payload that carries another message to an actor.

use core::any::{type_name, Any, TypeId};

use super::MessageTransport;

/// A payload that stands for the message it carries.
///
/// In Pekko a typed actor's message is the classic message itself, so its
/// `DeadLetterSuppression`, `NotInfluenceReceiveTimeout` and `ControlMessage`
/// markers are those of the message. The kernel reads the markers of an
/// envelope off the types named here, which must stay the same while the
/// envelope lives.
#[doc(hidden)]
pub trait MessageEnvelope: Any + Send + Sync {
  /// The declared type of the message, which dead letter logs name.
  type Message: 'static;

  /// Returns the type of the message.
  fn message_type_id(&self) -> TypeId;

  /// Returns the name of the concrete message, even when its declared type is erased.
  fn message_type_name(&self) -> &'static str {
    type_name::<Self::Message>()
  }

  /// Returns the transport when the serializer should see the enclosed message.
  fn transport(&self) -> Option<&dyn MessageTransport> {
    None
  }

  /// Returns the type that says whether the message influences the receive
  /// timeout: its own, unless the payload is not the message but only takes
  /// over that marker, as Pekko's typed `TimerMsg` does
  /// (`TimerSchedulerImpl.scala:120-123`).
  fn receive_timeout_type_id(&self) -> TypeId {
    self.message_type_id()
  }
}
