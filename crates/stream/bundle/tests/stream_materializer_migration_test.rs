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

//! Regression tests for `StreamMaterializer::with_supervisor` pre-attachment registry migration,
//! reattachment, clones made before the attachment, and prior `shutdown()` preservation (#2840).

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  boundary::FanoutPublisherBridge,
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::StageLogic,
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

/// A materializer whose publishers warn once `timeout_millis` have passed without a subscriber.
fn warning_after(timeout_millis: u64) -> StreamMaterializer {
  StreamMaterializer::new(
    StreamAttributes::defaults()
      .with_subscription_timeout_mode(SubscriptionTimeoutMode::Warn)
      .with_subscription_timeout_millis(timeout_millis),
  )
}

fn fanout(materializer: &StreamMaterializer) -> Arc<FanoutPublisherBridge<i32>> {
  materializer.create_fanout_publisher(&Attributes::none()).expect("fanout publisher")
}

fn start_supervisor(system: &mut ActorSystem) -> StreamSupervisor {
  let supervisor = StreamSupervisor::start(system).expect("stream supervisor");
  system.run_until_idle();
  supervisor
}

/// Hosts an island that keeps running until it is shut down.
fn host_idle_island(materializer: &StreamMaterializer) {
  let mut logic = StageLogic::new(Vec::new(), Vec::new());
  logic.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok::<(), StreamError>(())
  });
  materializer.materialize_interpreter(GraphInterpreter::new(vec![logic], Vec::new()), None).expect("idle island");
}

#[test]
fn reattachment_leaves_the_boundaries_of_the_previous_supervisor_in_place() {
  let mut system = ActorSystem::new("ReattachmentSpec", Arc::new(ChannelBoundary::new()));
  let first = start_supervisor(&mut system);
  let second = start_supervisor(&mut system);
  let stopped = start_supervisor(&mut system);
  StreamMaterializer::defaults().with_supervisor(&stopped).shutdown();
  system.run_until_idle();

  let sibling = warning_after(100).with_supervisor(&first);
  let publisher = fanout(&sibling);
  host_idle_island(&sibling);
  system.run_until_idle();
  assert_eq!(sibling.retained_count(), 2);

  let moved = sibling.clone().with_supervisor(&second);
  assert_eq!(moved.retained_count(), 0, "the second supervisor owns none of the first one's boundaries");
  assert_eq!(sibling.retained_count(), 2, "the first supervisor keeps its fanout and its island");

  let closed = sibling.clone().with_supervisor(&stopped);
  system.run_until_idle();
  assert!(closed.is_shutdown());
  assert_eq!(sibling.retained_count(), 2, "a stopped target must not abort boundaries it never owned");
  assert!(!publisher.is_stage_failed());

  moved.shutdown();
  system.run_until_idle();
  assert!(!sibling.is_shutdown());
  assert!(!publisher.is_stage_failed());

  sibling.shutdown();
  system.run_until_idle();
  assert!(publisher.is_stage_failed());
  assert_eq!(sibling.retained_count(), 0);
}

#[test]
fn clones_made_before_the_attachment_share_the_lifecycle_of_the_attached_materializer() {
  let mut system = ActorSystem::new("PreAttachmentCloneSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let base = warning_after(100);
  let by_attributes = base.with_attributes(Attributes::none());
  let by_prefix = base.with_name_prefix("derived");
  let before = fanout(&by_attributes);

  let attached = base.with_supervisor(&supervisor);
  assert_eq!(by_attributes.retained_count(), 1, "a clone keeps sight of the migrated boundary");
  let after = fanout(&by_prefix);
  assert_eq!(attached.retained_count(), 2, "a boundary of a clone belongs to the supervisor");

  by_prefix.advance_subscription_timeouts(100);
  assert_eq!((before.warn_count(), after.warn_count()), (1, 1));

  let rejoined = by_prefix.clone().with_supervisor(&supervisor);
  assert!(!rejoined.is_shutdown());
  assert_eq!(rejoined.retained_count(), 2);
  let other = start_supervisor(&mut system);
  let elsewhere = by_prefix.clone().with_supervisor(&other);
  assert!(!elsewhere.is_shutdown());
  assert_eq!((elsewhere.retained_count(), attached.retained_count()), (0, 2), "the first attachment owns them");

  attached.shutdown();
  system.run_until_idle();
  assert!(before.is_stage_failed());
  assert!(after.is_stage_failed(), "the shutdown must reach a boundary that a clone retained");
  assert!(by_attributes.is_shutdown());
  assert!(by_prefix.create_fanout_publisher::<i32>(&Attributes::none()).is_err());

  let live = start_supervisor(&mut system);
  assert!(by_prefix.with_supervisor(&live).is_shutdown(), "a later attachment does not reopen a closed materializer");
  assert!(!live.actor_ref().is_terminated());
}

#[test]
fn shutdown_of_a_clone_made_before_the_attachment_stops_the_supervisor() {
  let mut system = ActorSystem::new("PreAttachmentCloneShutdownSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let base = StreamMaterializer::defaults();
  let derived = base.clone();
  let publisher = fanout(&base);
  let attached = base.with_supervisor(&supervisor);

  derived.shutdown();
  system.run_until_idle();

  assert!(attached.is_shutdown());
  assert!(supervisor.actor_ref().is_terminated());
  assert!(publisher.is_stage_failed());
  assert_eq!(attached.retained_count(), 0);
}

#[test]
fn migrated_publisher_keeps_its_age_when_the_supervisor_time_is_ahead() {
  let mut system = ActorSystem::new("MigratedTimeoutSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let running = StreamMaterializer::defaults().with_supervisor(&supervisor);
  running.advance_subscription_timeouts(10_000);

  let standalone = warning_after(100);
  let aged = fanout(&standalone);
  standalone.advance_subscription_timeouts(40);
  let young = fanout(&standalone);
  let attached = standalone.with_supervisor(&supervisor);

  running.advance_subscription_timeouts(10_059);
  assert_eq!((aged.warn_count(), young.warn_count()), (0, 0), "no publisher waited for 100 ms yet");
  attached.advance_subscription_timeouts(10_060);
  assert_eq!((aged.warn_count(), young.warn_count()), (1, 0), "40 ms before and 60 ms after the attachment");
  attached.advance_subscription_timeouts(10_099);
  assert_eq!(young.warn_count(), 0);
  attached.advance_subscription_timeouts(10_100);
  assert_eq!(young.warn_count(), 1);
}

#[test]
fn migrated_publisher_keeps_its_age_when_the_standalone_time_is_ahead() {
  let mut system = ActorSystem::new("MigratedAheadSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let standalone = warning_after(100);
  standalone.advance_subscription_timeouts(5_000);
  let publisher = fanout(&standalone);
  let attached = standalone.with_supervisor(&supervisor);

  attached.advance_subscription_timeouts(5_099);
  assert_eq!(publisher.warn_count(), 0);
  attached.advance_subscription_timeouts(5_100);
  assert_eq!(publisher.warn_count(), 1);
}
