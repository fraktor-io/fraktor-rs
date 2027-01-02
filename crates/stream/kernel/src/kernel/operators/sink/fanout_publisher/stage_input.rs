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

//! What the publisher and its subscriptions send to the stage
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88`).

use crate::kernel::stage::callback::AsyncCallback;

/// The events of `registerPendingSubscribers`, `requestCallback` and `cancelCallback`.
pub(super) enum StageInput {
  /// New subscribers wait. Their subscriptions send their events through `inputs`.
  Register { inputs: AsyncCallback<StageInput> },
  /// A subscription requests elements.
  Request { reader: u64, elements: i64 },
  /// A subscription is cancelled.
  Cancel { reader: u64 },
}
