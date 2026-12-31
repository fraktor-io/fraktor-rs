// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Result of sending an [`AskRequest`](crate::context::AskRequest).

use alloc::sync::Arc;
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  time::Duration,
};

use fraktor_actor_kernel::kernel::UserValue;

use crate::{actor_ref::ActorRef, context::ErasedAskResponseMapper};

/// Metadata, captured request message, and response mapper produced by
/// [`AskRequest::send`](crate::context::AskRequest::send).
pub struct SentAsk<T: 'static> {
  pub(crate) target: ActorRef<Infallible>,
  pub(crate) response_timeout: Duration,
  pub(crate) response_type: TypeId,
  pub(crate) response_type_name: &'static str,
  pub(crate) request_type_name: &'static str,
  pub(crate) ask_message: UserValue<Option<Arc<dyn Any + Send + Sync>>>,
  pub(crate) map_response: UserValue<ErasedAskResponseMapper<T>>,
}

impl<T: 'static> SentAsk<T> {
  /// Returns the target actor reference with its message type erased.
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }

  /// Returns the timeout configured for this ask.
  pub fn response_timeout(&self) -> Duration {
    self.response_timeout
  }

  /// Returns the `TypeId` of the expected response message.
  pub fn response_type(&self) -> TypeId {
    self.response_type
  }

  /// Returns the type name of the expected response message.
  pub fn response_type_name(&self) -> &'static str {
    self.response_type_name
  }

  /// Returns the type name of the request message.
  pub fn request_type_name(&self) -> &'static str {
    self.request_type_name
  }

  /// Returns the captured request message, if any.
  pub fn ask_message(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
    self.ask_message.as_ref()
  }

  /// Returns the response mapper.
  pub fn map_response(&self) -> &ErasedAskResponseMapper<T> {
    &self.map_response
  }
}
