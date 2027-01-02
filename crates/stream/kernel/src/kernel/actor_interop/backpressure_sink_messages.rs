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

//! What the user gives a `Sink.actorRefWithBackpressure` (`ActorRefBackpressureSinkStage.scala:29-35`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message, UserValue};

use super::StageMessage;
use crate::kernel::{error::StreamError, sync::Arc};

type AdapterFn<T> = dyn Fn(&ActorRef, T) -> Message + Send + Sync;
type InitFn = dyn Fn(&ActorRef) -> Message + Send + Sync;
type AckMatchFn = dyn Fn(&Message) -> bool + Send + Sync;
type FailureFn = dyn Fn(StreamError) -> Message + Send + Sync;

/// The functions and the completion message of a sink, which its blueprint and its stages share.
///
/// The last of them drops all five side by side. Each keeps the panic of its own drop inside, so that
/// two of them never meet (#4178).
///
/// The completion message is made when a stage sends it, because making it may run code of the user. A
/// stream that fails or is cancelled never makes it.
pub(super) struct BackpressureSinkMessages<T> {
  pub(super) message_adapter: UserValue<Arc<AdapterFn<T>>>,
  pub(super) on_init_message: UserValue<Arc<InitFn>>,
  pub(super) is_ack: UserValue<Arc<AckMatchFn>>,
  pub(super) on_complete_message: UserValue<StageMessage>,
  pub(super) on_failure_message: UserValue<Arc<FailureFn>>,
}

impl<T> BackpressureSinkMessages<T> {
  pub(super) fn new(
    message_adapter: impl Fn(&ActorRef, T) -> Message + Send + Sync + 'static,
    on_init_message: impl Fn(&ActorRef) -> Message + Send + Sync + 'static,
    is_ack: Box<AckMatchFn>,
    on_complete_message: impl Into<StageMessage>,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    Self {
      message_adapter: UserValue::new(Arc::from(Box::new(message_adapter) as Box<AdapterFn<T>>)),
      on_init_message: UserValue::new(Arc::from(Box::new(on_init_message) as Box<InitFn>)),
      is_ack: UserValue::new(Arc::from(is_ack)),
      on_failure_message: UserValue::new(Arc::from(Box::new(on_failure_message) as Box<FailureFn>)),
      // The last one, because its conversion may run code of the user.
      on_complete_message: UserValue::new(on_complete_message.into()),
    }
  }
}

impl<T> Clone for BackpressureSinkMessages<T> {
  fn clone(&self) -> Self {
    Self {
      message_adapter: UserValue::new(self.message_adapter.clone()),
      on_init_message: UserValue::new(self.on_init_message.clone()),
      is_ack: UserValue::new(self.is_ack.clone()),
      on_complete_message: UserValue::new((*self.on_complete_message).clone()),
      on_failure_message: UserValue::new(self.on_failure_message.clone()),
    }
  }
}
