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

use core::any::TypeId;

use crate::kernel::actor::logging::{Debug, Error, Info, InitializeLogger, Warning};
use crate::kernel::actor::timer::{InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg};
use crate::kernel::actor::{NoSerializationVerificationNeeded, Terminated, UnhandledMessage};
use crate::kernel::io::dns::client::{Answer, Dropped, DuplicateId};
use crate::kernel::io::dns::dns_protocol::Resolved;
use crate::kernel::io::dns::resolver::{DidntDrop, DnsQuestionAnswer, InjectedDnsQuestionAnswer, QuestionPreInjection};
use crate::kernel::io::selection_handler::{ChannelRegistration, Retry, WorkerForCommand};
use crate::kernel::io::tcp::protocol::{CloseCommand, ConnectionClosed, TcpCommand, TcpEvent};
use crate::kernel::message::Message;

/// Recognizes the messages of the kernel that need no verification.
///
/// They are known by their types and not by the serialization extension: the
/// event stream and the loggers get log events before that extension exists.
pub(crate) struct LibraryMessages;

impl LibraryMessages {
  /// Returns whether `message` is one of the kernel's marked messages.
  pub(crate) fn includes(message: &Message) -> bool {
    let id = if message.transport().is_some() { message.marker_type_id() } else { message.payload_type_id() };
    // `Logging.scala:736`: every log event is marked, so the report of a failed
    // verification is not verified on its way to a logger.
    Self::is_marked::<Error>(id)
      || Self::is_marked::<Warning>(id)
      || Self::is_marked::<Info>(id)
      || Self::is_marked::<Debug>(id)
      // `Logging.scala:978`
      || Self::is_marked::<InitializeLogger>(id)
      // `Actor.scala:127-131`
      || Self::is_marked::<Terminated>(id)
      // `Actor.scala:297-301`
      || Self::is_marked::<UnhandledMessage>(id)
      // `TimerSchedulerImpl.scala:34-39`
      || Self::is_marked::<InfluenceReceiveTimeoutTimerMsg>(id)
      || Self::is_marked::<NotInfluenceReceiveTimeoutTimerMsg>(id)
      // `io/dns/DnsProtocol.scala:88-89`
      || Self::is_marked::<Resolved>(id)
      // `io/dns/internal/DnsClient.scala:52-57`
      || Self::is_marked::<Answer>(id)
      || Self::is_marked::<DuplicateId>(id)
      || Self::is_marked::<Dropped>(id)
      // `io/dns/internal/AsyncDnsResolver.scala:190-222`
      || Self::is_marked::<QuestionPreInjection>(id)
      || Self::is_marked::<DnsQuestionAnswer>(id)
      || Self::is_marked::<InjectedDnsQuestionAnswer>(id)
      || Self::is_marked::<DidntDrop>(id)
      // `io/SelectionHandler.scala:73,96-102`
      || Self::is_marked::<ChannelRegistration>(id)
      || Self::is_marked::<WorkerForCommand>(id)
      || Self::is_marked::<Retry>(id)
      // `io/Tcp.scala:115`
      || Self::is_marked::<TcpCommand>(id)
      || Self::is_marked::<CloseCommand>(id)
      || Self::is_marked::<TcpEvent>(id)
      || Self::is_marked::<ConnectionClosed>(id)
  }

  // A type that loses its marker no longer compiles here.
  fn is_marked<T: NoSerializationVerificationNeeded>(id: TypeId) -> bool {
    id == TypeId::of::<T>()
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
impl NoSerializationVerificationNeeded for Answer {}
impl NoSerializationVerificationNeeded for DuplicateId {}
impl NoSerializationVerificationNeeded for Dropped {}
impl NoSerializationVerificationNeeded for QuestionPreInjection {}
impl NoSerializationVerificationNeeded for DnsQuestionAnswer {}
impl NoSerializationVerificationNeeded for InjectedDnsQuestionAnswer {}
impl NoSerializationVerificationNeeded for DidntDrop {}
impl NoSerializationVerificationNeeded for ChannelRegistration {}
impl NoSerializationVerificationNeeded for WorkerForCommand {}
impl NoSerializationVerificationNeeded for Retry {}
impl NoSerializationVerificationNeeded for TcpCommand {}
impl NoSerializationVerificationNeeded for CloseCommand {}
impl NoSerializationVerificationNeeded for TcpEvent {}
impl NoSerializationVerificationNeeded for ConnectionClosed {}
