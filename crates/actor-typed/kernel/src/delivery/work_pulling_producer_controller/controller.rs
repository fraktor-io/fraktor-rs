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

//! Entry points of a work pulling producer controller.

use alloc::{collections::BTreeMap, string::String};

use fraktor_actor_kernel::kernel::collections::drop_one_by_one::DropOneByOne;

use super::{Command, RequestNext, Settings, Waiting, WorkerStats};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  delivery::{durable_producer_queue, ConsumerController},
  props::Props,
  receptionist::{Listing, Receptionist, ServiceKey},
};

/// Name that the controller logs under
/// (`WorkPullingProducerControllerImpl.scala:135`).
const LOGGER_NAME: &str = "org.apache.pekko.actor.typed.delivery.WorkPullingProducerController";

/// The command protocol and behavior factory for a producer whose messages go to the workers of a
/// service key.
#[derive(Clone, Debug)]
pub struct WorkPullingProducerController<T>(pub(super) Command<T>);

impl<T: Clone + Send + Sync + 'static> WorkPullingProducerController<T> {
  /// Creates a controller with the default settings of Pekko. `producer_id` is part of its log
  /// messages, and should be unique.
  #[must_use]
  pub fn create(
    producer_id: impl Into<String>,
    worker_service_key: ServiceKey<ConsumerController<T>>,
  ) -> Behavior<Self> {
    Self::with_settings(producer_id, worker_service_key, Settings::default())
  }

  /// Creates a controller with the given settings
  /// (`WorkPullingProducerController.scala:239-244`).
  ///
  /// # Panics
  ///
  /// Panics if `chunk_large_messages_bytes` of the producer controller settings is not zero,
  /// because work pulling does not send messages in chunks, and if their `resend_first_interval`
  /// is zero.
  #[must_use]
  pub fn with_settings(
    producer_id: impl Into<String>,
    worker_service_key: ServiceKey<ConsumerController<T>>,
    settings: Settings,
  ) -> Behavior<Self> {
    Self::build(producer_id.into(), worker_service_key, None, settings)
  }

  /// Creates a controller that keeps its messages in `durable_queue`, which it runs as its child
  /// `durable` (`WorkPullingProducerController.scala:239-244`).
  ///
  /// The controller sends the unconfirmed messages of the queue to its workers before it asks for
  /// the first message. It chooses a worker for each message, stores the message for that worker,
  /// and then sends it. A
  /// [`MessageWithConfirmation`](super::MessageWithConfirmation) gets its reply when the message is
  /// stored.
  ///
  /// The controller repeats an ask that the queue does not answer in time, and fails after
  /// [`durable_queue_retry_attempts`](crate::delivery::ProducerControllerSettings::durable_queue_retry_attempts)
  /// asks. It fails when the queue stops, too.
  ///
  /// # Panics
  ///
  /// Panics for the settings that [`with_settings`](Self::with_settings) refuses.
  #[must_use]
  pub fn with_durable_queue(
    producer_id: impl Into<String>,
    worker_service_key: ServiceKey<ConsumerController<T>>,
    durable_queue: Behavior<durable_producer_queue::Command<T>>,
    settings: Settings,
  ) -> Behavior<Self> {
    Self::build(producer_id.into(), worker_service_key, Some(durable_queue), settings)
  }

  /// `WorkPullingProducerControllerImpl.scala:125-153`.
  fn build(
    producer_id: String,
    worker_service_key: ServiceKey<ConsumerController<T>>,
    durable_queue: Option<Behavior<durable_producer_queue::Command<T>>>,
    settings: Settings,
  ) -> Behavior<Self> {
    let producer_settings = settings.producer_controller_settings;
    assert!(
      producer_settings.chunk_large_messages_bytes == 0,
      "Chunked messages not implemented for work-pulling yet."
    );
    assert!(!producer_settings.resend_first_interval.is_zero(), "delivery requires a positive resend_first_interval");
    Behaviors::setup(move |ctx| {
      ctx.set_logger_name(LOGGER_NAME);
      let key = worker_service_key.clone();
      let listing_adapter =
        ctx.message_adapter(move |listing: Listing| Self(Command::CurrentWorkers(listing.all_service_instances(&key))));
      ctx.system().receptionist().tell(Receptionist::subscribe(&worker_service_key, listing_adapter));
      let durable_queue = durable_queue.clone().map(|behavior| {
        let queue = ctx.spawn_with_props(behavior, "durable", Props::empty().with_dispatcher_same_as_parent());
        ctx.watch_with_any(&queue, Self(Command::DurableQueueTerminated));
        queue
      });
      let waiting = Waiting {
        producer_id: producer_id.clone(),
        self_ref: ctx.self_ref(),
        durable_queue,
        settings,
        stash: DropOneByOne::default(),
        producer: None,
        loaded: None,
      };
      let mdc = BTreeMap::from([("producerId".into(), producer_id.clone())]);
      Behaviors::with_mdc(mdc, |_| BTreeMap::new(), waiting.start(ctx))
    })
  }

  /// Connects the actor that produces one message for each request. A producer that was restarted
  /// sends this again, and gets the open request.
  ///
  /// The producer must run on this node. Otherwise the controller fails with
  /// [`DeliveryArgumentError`](crate::delivery::DeliveryArgumentError).
  #[must_use]
  pub const fn start(producer: ActorRef<RequestNext<T>>) -> Self {
    Self(Command::Start(producer))
  }

  /// Asks for information about the registered workers.
  #[must_use]
  pub const fn get_worker_stats(reply_to: ActorRef<WorkerStats>) -> Self {
    Self(Command::GetWorkerStats(reply_to))
  }
}
