// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests for `StreamMaterializer::with_supervisor` pre-attachment registry migration
//! and prior `shutdown()` preservation (#2840).

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
  traversal::Traversal,
};

#[test]
fn with_supervisor_migrates_pre_attachment_retained_boundaries_and_preserves_shutdown() {
  let mut system = ActorSystem::new("WithSupervisorMigrationSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  system.run_until_idle();

  // 1. Pre-attachment fanout publishers migrate into the supervisor's registry, respond to
  //    timeout advancement, release rebound tokens on normal completion, and abort on shutdown.
  let standalone = StreamMaterializer::new(
    StreamAttributes::defaults()
      .with_subscription_timeout_mode(SubscriptionTimeoutMode::Warn)
      .with_subscription_timeout_millis(100),
  );
  let fanout_for_shutdown = standalone.create_fanout_publisher::<i32>(&Attributes::none()).expect("fanout 1");
  let fanout_for_release = standalone.create_fanout_publisher::<i32>(&Attributes::none()).expect("fanout 2");
  assert_eq!(standalone.retained_count(), 2);

  let attached = standalone.with_supervisor(&supervisor);
  assert_eq!(attached.retained_count(), 2);

  fanout_for_release.complete_upstream();
  assert_eq!(attached.retained_count(), 1);

  attached.advance_subscription_timeouts(100);
  assert_eq!(fanout_for_shutdown.warn_count(), 1);

  attached.shutdown();
  system.run_until_idle();
  assert!(attached.is_shutdown());
  assert_eq!(attached.retained_count(), 0);
  assert!(fanout_for_shutdown.is_stage_failed());

  // 2. Attaching a pre-attachment boundary to an already shut-down supervisor aborts it immediately.
  let late_standalone = StreamMaterializer::defaults();
  let late_fanout = late_standalone.create_fanout_publisher::<i32>(&Attributes::none()).expect("late fanout");
  let late_attached = late_standalone.with_supervisor(&supervisor);
  assert!(late_attached.is_shutdown());
  assert_eq!(late_attached.retained_count(), 0);
  assert!(late_fanout.is_stage_failed());

  // 3. Prior shutdown() on a standalone materializer is preserved after with_supervisor(&live_sup)
  //    without shutting down the live supervisor.
  let live_supervisor = StreamSupervisor::start(&system).expect("live supervisor");
  system.run_until_idle();
  let already_closed = StreamMaterializer::defaults();
  already_closed.shutdown();
  assert!(already_closed.is_shutdown());
  let still_closed = already_closed.with_supervisor(&live_supervisor);
  assert!(still_closed.is_shutdown());
  assert!(!live_supervisor.actor_ref().is_terminated());
  assert!(still_closed.materialize_traversal(&Traversal::empty()).is_err());
  assert!(still_closed.create_fanout_publisher::<i32>(&Attributes::none()).is_err());
}
