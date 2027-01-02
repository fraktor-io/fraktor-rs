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

//! The subscription of one subscriber (`FanoutPublisherBridgeSubscription`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:173-184`).

use super::stage_input::StageInput;
use crate::kernel::{boundary::Subscription, error::StreamError, stage::callback::AsyncCallback};

/// Sends requests to the stage, which handles them in its actor.
pub(super) struct FanoutPublisherBridgeSubscription {
  reader: u64,
  inputs: AsyncCallback<StageInput>,
}

impl FanoutPublisherBridgeSubscription {
  pub(super) const fn new(reader: u64, inputs: AsyncCallback<StageInput>) -> Self {
    Self { reader, inputs }
  }
}

impl Subscription for FanoutPublisherBridgeSubscription {
  fn request(&self, elements: i64) -> Result<(), StreamError> {
    self.inputs.invoke(StageInput::Request { reader: self.reader, elements });
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.inputs.invoke(StageInput::Cancel { reader: self.reader });
    Ok(())
  }
}
