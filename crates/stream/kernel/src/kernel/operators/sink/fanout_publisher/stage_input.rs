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

//! What the publisher and its subscriptions send to the stage (`FanoutPublisherBridgeStage.scala:67-83`).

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
