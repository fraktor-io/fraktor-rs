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

//! Built-in attribute kind discriminant (`Attributes.scala:81-92,407-450`).

/// Discriminant for stream attributes participating in priority resolution and async detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttributeKind {
  /// Input buffer sizing attribute (`Attributes.InputBuffer`).
  InputBuffer,
  /// Execution dispatcher attribute (`ActorAttributes.Dispatcher`).
  Dispatcher,
  /// Explicit asynchronous boundary marker (`Attributes.AsyncBoundary`).
  AsyncBoundary,
  /// Stage or section name (`Attributes.Name`).
  Name,
  /// Supervision decider attribute (`ActorAttributes.SupervisionStrategy`).
  SupervisionStrategy,
  /// Cancellation strategy attribute (`Attributes.CancellationStrategy`).
  CancellationStrategy,
  /// Subscription timeout attribute (`ActorAttributes.StreamSubscriptionTimeout`).
  SubscriptionTimeout,
  /// Fixed buffer size limit attribute (`ActorAttributes.MaxFixedBufferSize`).
  MaxFixedBufferSize,
  /// Synchronous processing limit attribute (`ActorAttributes.SyncProcessingLimit`).
  SyncProcessingLimit,
  /// User-defined attribute, resolved by its concrete type instead of by kind.
  Custom,
}
