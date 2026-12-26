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

//! Settings of a consumer controller.

use core::time::Duration;

/// Default flow-control window
/// (`pekko.reliable-delivery.consumer-controller.flow-control-window = 50`).
const DEFAULT_FLOW_CONTROL_WINDOW: u32 = 50;
/// Default minimum retry interval
/// (`pekko.reliable-delivery.consumer-controller.resend-interval-min = 2s`).
const DEFAULT_RESEND_INTERVAL_MIN: Duration = Duration::from_secs(2);
/// Default maximum retry interval
/// (`pekko.reliable-delivery.consumer-controller.resend-interval-max = 30s`).
const DEFAULT_RESEND_INTERVAL_MAX: Duration = Duration::from_secs(30);

/// Settings of a [`ConsumerController`](super::ConsumerController), mirroring
/// `ConsumerController.Settings` (`ConsumerController.scala:202-292`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsumerControllerSettings {
  /// Number of messages in flight between the two controllers. The consumer
  /// controller requests more when half of the window has been used.
  ///
  /// Use a window of 3 or more. A window of 1 or 2 never asks the producer for a second message.
  /// A window of 0 is accepted: the first message is delivered, and its confirmation fails the
  /// controller with
  /// [`DeliveryArgumentError::ConfirmedBeyondRequest`](super::DeliveryArgumentError::ConfirmedBeyondRequest),
  /// because the confirmed sequence is past the requested one (`ConsumerController.scala:217,239-245`,
  /// `ProducerControllerImpl.scala:102-108`).
  pub flow_control_window: u32,
  /// Shortest interval between two retries of a request.
  pub resend_interval_min: Duration,
  /// Longest interval between two retries of a request.
  pub resend_interval_max: Duration,
  /// Lost messages are not sent again, and a gap in the sequence is accepted.
  /// The producer controller then keeps no unconfirmed messages.
  pub only_flow_control: bool,
}

impl Default for ConsumerControllerSettings {
  /// The values of Pekko's `reference.conf`.
  fn default() -> Self {
    Self {
      flow_control_window: DEFAULT_FLOW_CONTROL_WINDOW,
      resend_interval_min: DEFAULT_RESEND_INTERVAL_MIN,
      resend_interval_max: DEFAULT_RESEND_INTERVAL_MAX,
      only_flow_control: false,
    }
  }
}
