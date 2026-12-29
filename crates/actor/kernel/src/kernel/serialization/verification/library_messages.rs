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

//! The messages of the kernel that carry the marker.

use crate::kernel::actor::logging::{Debug, Error, Info, InitializeLogger, Warning};
use crate::kernel::actor::timer::{InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg};
use crate::kernel::actor::{NoSerializationVerificationNeeded, Terminated, UnhandledMessage};
use crate::kernel::io::dns::dns_protocol::Resolved;
use crate::kernel::message::Message;

/// Recognizes the messages of the kernel that need no verification.
///
/// They are known by their types and not by the serialization extension: the
/// event stream and the loggers get log events before that extension exists.
pub(crate) struct LibraryMessages;

impl LibraryMessages {
  /// Returns whether `message` is one of the kernel's marked messages.
  pub(crate) fn includes(message: &Message) -> bool {
    // `Logging.scala:736`: every log event is marked, so the report of a failed
    // verification is not verified on its way to a logger.
    Self::is_marked::<Error>(message)
      || Self::is_marked::<Warning>(message)
      || Self::is_marked::<Info>(message)
      || Self::is_marked::<Debug>(message)
      // `Logging.scala:978`
      || Self::is_marked::<InitializeLogger>(message)
      // `Actor.scala:127-131`
      || Self::is_marked::<Terminated>(message)
      // `Actor.scala:297-301`
      || Self::is_marked::<UnhandledMessage>(message)
      // `TimerSchedulerImpl.scala:34-39`
      || Self::is_marked::<InfluenceReceiveTimeoutTimerMsg>(message)
      || Self::is_marked::<NotInfluenceReceiveTimeoutTimerMsg>(message)
      // `io/dns/DnsProtocol.scala:88-89`
      || Self::is_marked::<Resolved>(message)
  }

  // A type that loses its marker no longer compiles here.
  fn is_marked<T: NoSerializationVerificationNeeded>(message: &Message) -> bool {
    message.is::<T>()
  }
}

impl NoSerializationVerificationNeeded for Error {}
impl NoSerializationVerificationNeeded for Warning {}
impl NoSerializationVerificationNeeded for Info {}
impl NoSerializationVerificationNeeded for Debug {}
impl NoSerializationVerificationNeeded for InitializeLogger {}
impl NoSerializationVerificationNeeded for Terminated {}
impl NoSerializationVerificationNeeded for UnhandledMessage {}
impl NoSerializationVerificationNeeded for InfluenceReceiveTimeoutTimerMsg {}
impl NoSerializationVerificationNeeded for NotInfluenceReceiveTimeoutTimerMsg {}
impl NoSerializationVerificationNeeded for Resolved {}
