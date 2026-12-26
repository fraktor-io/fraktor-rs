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

//! Consumer controller entry points.

use core::time::Duration;

use super::{Confirmed, Consumer, ConsumerCommand, ConsumerControllerSettings, Delivery, ProducerController};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  receptionist::{Receptionist, ServiceKey},
};

/// The command protocol and behavior factory for a local consumer controller.
#[derive(Clone, Debug)]
pub struct ConsumerController<T>(pub(super) ConsumerCommand<T>);

impl<T: Clone + Send + Sync + 'static> ConsumerController<T> {
  /// Uses the default Pekko flow-control window of 50 and retry intervals of
  /// 2s to 30s.
  #[must_use]
  pub fn create() -> Behavior<Self> {
    Self::with_settings(ConsumerControllerSettings::default())
  }

  /// Creates a controller with a bounded number of outstanding messages and
  /// default Pekko retry intervals of 2s to 30s.
  ///
  /// The controller requests half of the window, rounded down, whenever that many messages are
  /// left. Use a window of 3 or more. With a window of 1 or 2 the producer is never asked for a
  /// second message, so the delivery stops after the first one, as in Pekko. With a window of 0,
  /// the first message is delivered and its confirmation fails the controller with
  /// [`IllegalArgumentException`](fraktor_actor_kernel::kernel::actor::error::IllegalArgumentException),
  /// matching Pekko (`ConsumerController.scala:217,239-245`, `ProducerControllerImpl.scala:102-108`).
  #[must_use]
  pub fn with_window(size: u32) -> Behavior<Self> {
    Self::with_settings(ConsumerControllerSettings { flow_control_window: size, ..Default::default() })
  }

  /// Creates a controller with a bounded flow-control window and configurable
  /// retry backoff bounds (`resend-interval-min`, `resend-interval-max`).
  ///
  /// A window of `0` is accepted without panicking; the controller delivers the
  /// first message and fails on its confirmation with
  /// [`IllegalArgumentException`](fraktor_actor_kernel::kernel::actor::error::IllegalArgumentException),
  /// matching Pekko (`ConsumerController.scala:217,239-245`, `ProducerControllerImpl.scala:102-108`).
  ///
  /// # Panics
  ///
  /// Panics if `resend_interval_min` is zero or
  /// `resend_interval_max < resend_interval_min`.
  #[must_use]
  pub fn with_retry_intervals(
    size: u32,
    resend_interval_min: Duration,
    resend_interval_max: Duration,
  ) -> Behavior<Self> {
    Self::with_settings(ConsumerControllerSettings {
      flow_control_window: size,
      resend_interval_min,
      resend_interval_max,
      ..Default::default()
    })
  }

  /// Creates a controller with the given settings
  /// (`ConsumerController.scala:299-300`).
  ///
  /// # Panics
  ///
  /// Panics if `resend_interval_min` is zero or
  /// `resend_interval_max < resend_interval_min`.
  #[must_use]
  pub fn with_settings(settings: ConsumerControllerSettings) -> Behavior<Self> {
    Self::controller(None, settings)
  }

  /// Creates a controller that registers itself to the receptionist with
  /// `service_key`, so that subscribers of the key find it
  /// (`ConsumerController.scala:302-313`, `ConsumerControllerImpl.scala:134-136`).
  ///
  /// # Panics
  ///
  /// Panics if `resend_interval_min` is zero or
  /// `resend_interval_max < resend_interval_min`.
  #[must_use]
  pub fn with_service_key(service_key: ServiceKey<Self>, settings: ConsumerControllerSettings) -> Behavior<Self> {
    Self::controller(Some(service_key), settings)
  }

  fn controller(service_key: Option<ServiceKey<Self>>, settings: ConsumerControllerSettings) -> Behavior<Self> {
    let (min, max) = (settings.resend_interval_min, settings.resend_interval_max);
    assert!(!min.is_zero(), "delivery requires a positive resend_interval_min");
    assert!(max >= min, "resend_interval_max must be at least resend_interval_min");
    Behaviors::with_timers(move |timers| {
      let service_key = service_key.clone();
      Behaviors::setup(move |ctx| {
        if let Some(key) = &service_key {
          ctx.system().receptionist().tell(Receptionist::register(key, ctx.self_ref()));
        }
        let confirm_to = ctx.message_adapter(|_: Confirmed| Self(ConsumerCommand::Confirm));
        let mut consumer = Consumer::new(settings, confirm_to, timers.clone());
        consumer.start_retry_timer();
        consumer.behavior()
      })
    })
  }

  /// Connects the destination that confirms deliveries one at a time.
  ///
  /// A consumer that was restarted sends this command again and receives the
  /// message in flight again, with the same `seq_nr`. It can therefore see a
  /// sequence twice and drops the duplicate by `seq_nr`.
  ///
  /// Confirm each message once. [`Confirmed`] carries no sequence number, so a
  /// second one for the same message, or a late one from the previous
  /// consumer, confirms the message in flight at that time. The producer then
  /// does not send that message again, also when this controller stops.
  ///
  /// The destination must run on this node. Otherwise the controller fails with
  /// [`IllegalArgumentException`](fraktor_actor_kernel::kernel::actor::error::IllegalArgumentException).
  #[must_use]
  pub const fn start(consumer: ActorRef<Delivery<T>>) -> Self {
    Self(ConsumerCommand::Start(consumer))
  }

  /// Connects to a producer controller. Messages wait until the destination is
  /// available. A consumer controller connected to another producer controller
  /// discards the messages of that one from now on.
  #[must_use]
  pub const fn register_to_producer_controller(producer: ActorRef<ProducerController<T>>) -> Self {
    Self(ConsumerCommand::Register(producer))
  }

  /// Stops the controller after the messages that it holds have been delivered
  /// and confirmed, or at once when it holds none
  /// (`ConsumerController.scala:137`, `ConsumerControllerImpl.scala:700-709`).
  ///
  /// The last confirmation is sent to the producer controller, so a replacement
  /// starts at the next message.
  #[must_use]
  pub const fn deliver_then_stop() -> Self {
    Self(ConsumerCommand::DeliverThenStop)
  }
}
