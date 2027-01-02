// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The materialized publisher (`FanoutPublisherBridgePublisher`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:189-246`).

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
