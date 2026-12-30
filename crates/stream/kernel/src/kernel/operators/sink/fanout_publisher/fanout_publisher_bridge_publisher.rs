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

//! The materialized publisher (`FanoutPublisherBridgePublisher`, `FanoutPublisherBridgeStage.scala:189-246`).

use super::{pending_subscribers::PendingSubscribers, stage_input::StageInput};
use crate::kernel::{
  boundary::{Publisher, Subscriber},
  error::StreamError,
  stage::callback::AsyncCallback,
  sync::Arc,
};

/// Passes subscribers on to the stage, and answers them itself once the stage has stopped.
pub(super) struct FanoutPublisherBridgePublisher<T> {
  pending: Arc<PendingSubscribers<T>>,
  inputs: AsyncCallback<StageInput>,
}

impl<T> FanoutPublisherBridgePublisher<T> {
  pub(super) const fn new(pending: Arc<PendingSubscribers<T>>, inputs: AsyncCallback<StageInput>) -> Self {
    Self { pending, inputs }
  }
}

impl<T: Send + 'static> Publisher<T> for FanoutPublisherBridgePublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    if self.pending.add(subscriber) {
      self.inputs.invoke(StageInput::Register { inputs: self.inputs.clone() });
    }
    Ok(())
  }
}
