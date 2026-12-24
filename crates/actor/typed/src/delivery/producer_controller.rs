// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Producer controller entry points.

use alloc::string::String;

use super::{ConsumerController, ProducerCommand, ProducerConnection, RequestNext};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

/// The command protocol and behavior factory for a local producer controller.
#[derive(Clone, Debug)]
pub struct ProducerController<T>(pub(super) ProducerCommand<T>);

impl<T: Clone + Send + Sync + 'static> ProducerController<T> {
  /// Creates a controller for a single producer and consumer pair.
  #[must_use]
  pub fn create(producer_id: impl Into<String>) -> Behavior<Self> {
    let id = producer_id.into();
    Behaviors::setup(move |ctx| {
      let send_to = ctx.message_adapter(|message| Self(ProducerCommand::Send(message)));
      let ask_to = ctx.message_adapter(|message| Self(ProducerCommand::SendWithConfirmation(message)));
      ProducerConnection { id: id.clone(), self_ref: ctx.self_ref(), send_to, ask_to }.behavior(None, None)
    })
  }

  /// Connects the actor that produces one message for each request.
  ///
  /// The producer must run on this node. When a connected controller is started again with one on
  /// another node, it fails with
  /// [`IllegalArgumentException`](fraktor_actor_kernel::kernel::actor::error::IllegalArgumentException).
  #[must_use]
  pub const fn start(producer: ActorRef<RequestNext<T>>) -> Self {
    Self(ProducerCommand::Start(producer))
  }

  /// Connects a consumer controller from the producer side. A consumer that was
  /// connected to another producer controller switches to this one when the first
  /// message arrives.
  #[must_use]
  pub const fn register_consumer(consumer: ActorRef<ConsumerController<T>>) -> Self {
    Self(ProducerCommand::Register(consumer))
  }
}
