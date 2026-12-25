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

//! Signals of a subscriber to the output of an island (`ActorGraphInterpreter.scala:330-361`).

use crate::kernel::stage::callback::AsyncCallback;

/// Asynchronous signal that a subscriber outside every island sends to an island.
pub(crate) enum SubscriberBoundaryEvent {
  /// A subscriber waits for its subscription, which signals through the callback (`SubscribePending`).
  SubscribePending(AsyncCallback<Self>),
  /// The subscriber requested elements (`RequestMore`).
  RequestMore(i64),
  /// The subscriber cancelled (`Cancel`).
  Cancel,
}
