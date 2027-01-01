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

//! Regression tests for `StreamMaterializer::with_supervisor`: reattachment, clones made before the attachment, and
//! prior `shutdown()` preservation (#2840).
//!
//! A stream runs only on a materializer that has a supervisor, so these tests retain their boundaries behind the
//! attachment. The unit tests of the retention registry move boundaries that it has had before.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::StageLogic,
  stage_actor::StreamSupervisor,
  traversal::{NotUsed, Traversal},
};

/// A subscriber that asks for nothing.
struct Silent;

impl Subscriber<i32> for Silent {
  fn on_subscribe(&self, _subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

fn run_on(materializer: &StreamMaterializer, upstream: Arc<ActorOutputBoundary<i32>>) -> Result<NotUsed, StreamError> {
  Source::from_publisher(upstream).run_with(&Sink::from_subscriber(Arc::new(Silent)), materializer)
}

/// The upstream of a new stream, which is one boundary that `materializer` retains.
fn retained(materializer: &StreamMaterializer) -> Arc<ActorOutputBoundary<i32>> {
  let upstream = ActorOutputBoundary::new();
  run_on(materializer, upstream.clone()).expect("the stream runs");
  upstream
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
fn an_attached_materializer_forgets_ended_boundaries_and_aborts_the_others() {
  let mut system = ActorSystem::new("WithSupervisorRetentionSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let attached = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let (running, ended) = (retained(&attached), retained(&attached));
  assert_eq!(attached.retained_count(), 2);

  ended.complete_upstream();
  assert_eq!(attached.retained_count(), 1);

  attached.shutdown();
  system.run_until_idle();
  assert!(attached.is_shutdown());
  assert_eq!(attached.retained_count(), 0);
  assert!(running.is_downstream_cancelled());
  assert!(!ended.is_downstream_cancelled(), "the shutdown has nothing to tell an ended stream");

  let late = StreamMaterializer::defaults().with_supervisor(&supervisor);
  assert!(late.is_shutdown(), "a stopped supervisor closes a materializer that gets it");
  assert!(run_on(&late, ActorOutputBoundary::new()).is_err());
}

#[test]
fn with_supervisor_preserves_a_prior_shutdown() {
  let mut system = ActorSystem::new("WithSupervisorShutdownSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let already_closed = StreamMaterializer::defaults();
  already_closed.shutdown();
  assert!(already_closed.is_shutdown());

  let still_closed = already_closed.with_supervisor(&supervisor);

  assert!(still_closed.is_shutdown());
  assert!(!supervisor.actor_ref().is_terminated());
  assert!(still_closed.materialize_traversal(&Traversal::empty()).is_err());
  assert!(run_on(&still_closed, ActorOutputBoundary::new()).is_err());
}

#[test]
fn reattachment_leaves_the_boundaries_of_the_previous_supervisor_in_place() {
  let mut system = ActorSystem::new("ReattachmentSpec", Arc::new(ChannelBoundary::new()));
  let first = start_supervisor(&mut system);
  let second = start_supervisor(&mut system);
  let stopped = start_supervisor(&mut system);
  StreamMaterializer::defaults().with_supervisor(&stopped).shutdown();
  system.run_until_idle();

  let sibling = StreamMaterializer::defaults().with_supervisor(&first);
  let upstream = retained(&sibling);
  host_idle_island(&sibling);
  system.run_until_idle();
  assert_eq!(sibling.retained_count(), 2);

  let moved = sibling.clone().with_supervisor(&second);
  assert_eq!(moved.retained_count(), 0, "the second supervisor owns none of the first one's boundaries");
  assert_eq!(sibling.retained_count(), 2, "the first supervisor keeps its subscription and its island");

  let closed = sibling.clone().with_supervisor(&stopped);
  system.run_until_idle();
  assert!(closed.is_shutdown());
  assert_eq!(sibling.retained_count(), 2, "a stopped target must not abort boundaries it never owned");
  assert!(!upstream.is_downstream_cancelled());

  moved.shutdown();
  system.run_until_idle();
  assert!(!sibling.is_shutdown());
  assert!(!upstream.is_downstream_cancelled());

  sibling.shutdown();
  system.run_until_idle();
  assert!(upstream.is_downstream_cancelled());
  assert_eq!(sibling.retained_count(), 0);
}

#[test]
fn clones_made_before_the_attachment_share_the_lifecycle_of_the_attached_materializer() {
  let mut system = ActorSystem::new("PreAttachmentCloneSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = start_supervisor(&mut system);
  let base = StreamMaterializer::defaults();
  let by_attributes = base.with_attributes(Attributes::none());
  let by_prefix = base.with_name_prefix("derived");

  let attached = base.with_supervisor(&supervisor);
  let upstream = retained(&attached);
  assert_eq!(by_attributes.retained_count(), 1, "a clone sees the boundary of the attached materializer");

  let rejoined = by_prefix.clone().with_supervisor(&supervisor);
  assert!(!rejoined.is_shutdown());
  let joined = retained(&rejoined);
  assert_eq!((rejoined.retained_count(), attached.retained_count()), (2, 2), "both use one supervisor");
  let other = start_supervisor(&mut system);
  let elsewhere = by_prefix.clone().with_supervisor(&other);
  assert!(!elsewhere.is_shutdown());
  assert_eq!((elsewhere.retained_count(), attached.retained_count()), (0, 2), "the first attachment owns them");

  attached.shutdown();
  system.run_until_idle();
  assert!(upstream.is_downstream_cancelled());
  assert!(joined.is_downstream_cancelled(), "the shutdown must reach a boundary that a clone retained");
  assert!(by_attributes.is_shutdown());
  assert!(run_on(&by_prefix, ActorOutputBoundary::new()).is_err());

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
  let attached = base.with_supervisor(&supervisor);
  let upstream = retained(&attached);

  derived.shutdown();
  system.run_until_idle();

  assert!(attached.is_shutdown());
  assert!(supervisor.actor_ref().is_terminated());
  assert!(upstream.is_downstream_cancelled());
  assert_eq!(attached.retained_count(), 0);
}
