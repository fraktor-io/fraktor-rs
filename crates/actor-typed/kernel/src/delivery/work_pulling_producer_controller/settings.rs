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

//! Settings of a work pulling producer controller.

use core::time::Duration;

use crate::delivery::ProducerControllerSettings;

/// Default number of messages that can wait for a worker
/// (`pekko.reliable-delivery.work-pulling.producer-controller.buffer-size = 1000`).
const DEFAULT_BUFFER_SIZE: usize = 1000;

/// Default time that a worker has to confirm a message
/// (`pekko.reliable-delivery.work-pulling.producer-controller.internal-ask-timeout = 60s`).
const DEFAULT_INTERNAL_ASK_TIMEOUT: Duration = Duration::from_secs(60);

/// Settings of a [`WorkPullingProducerController`](super::WorkPullingProducerController), mirroring
/// `WorkPullingProducerController.Settings` (`WorkPullingProducerController.scala:188-227`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
  /// Number of messages that can wait while no worker has demand. One more fails the controller
  /// with [`DeliveryArgumentError`](crate::delivery::DeliveryArgumentError).
  pub buffer_size: usize,
  /// Time after which the controller does not wait for a confirmation any more. The message stays
  /// unconfirmed, and the next request of the worker can still confirm it.
  pub internal_ask_timeout: Duration,
  /// Settings of the producer controller that each worker gets, and of the durable queue. Messages
  /// cannot be sent in chunks.
  pub producer_controller_settings: ProducerControllerSettings,
}

impl Default for Settings {
  /// The values of Pekko's `reference.conf`.
  fn default() -> Self {
    Self {
      buffer_size: DEFAULT_BUFFER_SIZE,
      internal_ask_timeout: DEFAULT_INTERNAL_ASK_TIMEOUT,
      producer_controller_settings: ProducerControllerSettings::default(),
    }
  }
}
