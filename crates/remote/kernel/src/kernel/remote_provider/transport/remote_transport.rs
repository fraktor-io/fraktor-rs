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

//! The transport that a remote provider sends through (`RemoteTransport.scala:56-117`).

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, dispatch::SystemMessage, message::Message, Done};
use fraktor_actor_kernel_domain::actor::Address;

use super::RemoteTransportError;
use crate::kernel::remote_provider::RemoteActorRef;

/// Sends messages to other systems and receives theirs.
///
/// Mirrors `RemoteTransport`. Where Pekko throws, a method returns a [`RemoteTransportError`]. The
/// provider owns the transport, and the system owns the provider: an implementation must refer to its
/// system weakly, or neither of them is ever dropped.
///
/// The provider holds no lock when it calls a transport, so that a transport may use the system.
pub trait RemoteTransport: Send + Sync + 'static {
  /// Starts to listen. The [`default_address`](Self::default_address) is known when it returns.
  ///
  /// # Errors
  ///
  /// Returns [`RemoteTransportError`] when the transport cannot listen. The system then does not start.
  fn start(&self) -> Result<(), RemoteTransportError>;

  /// The addresses that this system is reached at, none before the start.
  fn addresses(&self) -> &[Address];

  /// The address that references of this system carry elsewhere, `None` before the start.
  fn default_address(&self) -> Option<&Address>;

  /// Returns the address of this system that `remote` is to reach it at.
  ///
  /// # Errors
  ///
  /// Returns [`RemoteTransportError`] when the transport has no such address.
  fn local_address_for_remote(&self, remote: &Address) -> Result<Address, RemoteTransportError>;

  /// Sends `message` to `recipient`. `sender` is `None` for a message without one.
  ///
  /// # Errors
  ///
  /// Returns [`RemoteTransportError`] when the message was not taken. The provider then logs the error, and
  /// the message becomes a dead letter.
  fn send(
    &self,
    message: &Message,
    sender: Option<&ActorRef>,
    recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError>;

  /// Sends a system message to `recipient`. Pekko sends one through `send` as well, without a sender.
  ///
  /// # Errors
  ///
  /// Returns [`RemoteTransportError`] as [`send`](Self::send) does.
  fn send_system_message(
    &self,
    message: &SystemMessage,
    recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError>;

  /// Ends the association with the system at `address`, for good when its `uid` is known.
  fn quarantine(&self, address: &Address, uid: Option<i64>, reason: &str);

  /// The uid that tells this incarnation of the system from others at the same address.
  fn system_uid(&self) -> i64;

  /// Flushes the associations and shuts the transport down.
  ///
  /// The future completes when the transport is down, whether that worked or not. The system does not end
  /// before.
  fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<Done, RemoteTransportError>> + Send>>;
}
