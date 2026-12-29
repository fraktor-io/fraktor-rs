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

//! Settings of a producer controller.

use core::time::Duration;

/// Default interval for resending the first unconfirmed message
/// (`pekko.reliable-delivery.producer-controller.durable-queue.resend-first-interval = 1s`).
const DEFAULT_RESEND_FIRST_INTERVAL: Duration = Duration::from_secs(1);

/// Default time that the durable queue has for an answer
/// (`pekko.reliable-delivery.producer-controller.durable-queue.request-timeout = 3s`).
const DEFAULT_DURABLE_QUEUE_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

/// Default number of asks before the controller gives up
/// (`pekko.reliable-delivery.producer-controller.durable-queue.retry-attempts = 10`).
const DEFAULT_DURABLE_QUEUE_RETRY_ATTEMPTS: u32 = 10;

/// Settings of a [`ProducerController`](super::ProducerController), mirroring
/// `ProducerController.Settings` (`ProducerController.scala:158-255`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerControllerSettings {
  /// Interval at which the first unconfirmed message is sent again.
  pub resend_first_interval: Duration,
  /// Messages are serialized and split into chunks of this many bytes, which the
  /// consumer controller puts together again. `0` turns this off
  /// (`pekko.reliable-delivery.producer-controller.chunk-large-messages = off`).
  ///
  /// The message type needs a serializer in the serialization extension of the
  /// actor system. Without one, the producer controller fails on the first
  /// message.
  pub chunk_large_messages_bytes: u32,
  /// Time that the durable queue has to load its state or to store a message.
  pub durable_queue_request_timeout: Duration,
  /// Number of times that the durable queue is asked before the controller fails with
  /// [`TimeoutError`](fraktor_actor_kernel::kernel::routing::TimeoutError).
  pub durable_queue_retry_attempts: u32,
}

impl Default for ProducerControllerSettings {
  /// The values of Pekko's `reference.conf`.
  fn default() -> Self {
    Self {
      resend_first_interval: DEFAULT_RESEND_FIRST_INTERVAL,
      chunk_large_messages_bytes: 0,
      durable_queue_request_timeout: DEFAULT_DURABLE_QUEUE_REQUEST_TIMEOUT,
      durable_queue_retry_attempts: DEFAULT_DURABLE_QUEUE_RETRY_ATTEMPTS,
    }
  }
}
