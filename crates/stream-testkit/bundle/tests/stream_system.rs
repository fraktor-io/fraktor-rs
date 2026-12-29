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

//! The actor system that runs the streams of a test (`StreamSpec`, `StreamSpec.scala:30-44`).

use std::{ops::Deref, sync::Arc};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, dispatch_settings::DispatchSettings, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

/// A materializer together with the actor system that hosts its islands.
pub(crate) struct StreamSystem {
  materializer: StreamMaterializer,
  system: ActorSystem,
}

impl StreamSystem {
  pub(crate) fn start() -> Self {
    Self::with_attributes(Attributes::none())
  }

  pub(crate) fn with_attributes(attributes: Attributes) -> Self {
    Self::with_materializer(StreamMaterializer::from_attributes(attributes), &[])
  }

  pub(crate) fn with_stream_attributes(attributes: StreamAttributes) -> Self {
    Self::with_materializer(StreamMaterializer::new(attributes), &[])
  }

  /// Starts a system that knows the dispatchers `ids` in addition to the default ones.
  pub(crate) fn with_dispatchers(attributes: Attributes, ids: &[&str]) -> Self {
    Self::with_materializer(StreamMaterializer::from_attributes(attributes), ids)
  }

  /// Starts the system `name`, which knows the dispatchers `ids` and has the dispatcher `settings`.
  pub(crate) fn named(name: &str, ids: &[&str], settings: DispatchSettings) -> Self {
    Self::build(name, StreamMaterializer::defaults(), ids, settings)
  }

  pub(crate) const fn actors(&mut self) -> &mut ActorSystem {
    &mut self.system
  }

  fn with_materializer(materializer: StreamMaterializer, ids: &[&str]) -> Self {
    Self::build("StreamSpec", materializer, ids, DispatchSettings::new())
  }

  fn build(name: &str, materializer: StreamMaterializer, ids: &[&str], settings: DispatchSettings) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let default = boundary.default_dispatcher_executor_factory().expect("default executor");
    let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
    let known = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, default.clone(), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let dispatchers = ids.iter().fold(known, |table, id| table.with_executor(id, default.clone(), Throughput::new(5)));
    let setup =
      ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(settings);
    let system = ActorSystem::with_setup(name, boundary, setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    Self { materializer: materializer.with_supervisor(&supervisor), system }
  }
}

impl Deref for StreamSystem {
  type Target = StreamMaterializer;

  fn deref(&self) -> &StreamMaterializer {
    &self.materializer
  }
}
