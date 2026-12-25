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

//! Per-materialization environment passed to stage creation (`Materializer`).

use crate::{
  async_time::StageTimerRegistry,
  kernel::{attributes::Attributes, materializer::StreamMaterializer, stage_actor::StreamSupervisor},
};

/// Resources belonging to one materialization, kept out of reusable blueprints.
#[derive(Clone, Default)]
pub struct MaterializationEnv {
  supervisor: Option<StreamSupervisor>,
  timers: Option<StageTimerRegistry>,
  defaults: Option<Attributes>,
  materializer: Option<StreamMaterializer>,
}

impl MaterializationEnv {
  /// Creates an empty environment for pure stages that need neither a supervisor nor timers.
  #[must_use]
  pub const fn empty() -> Self {
    Self { supervisor: None, timers: None, defaults: None, materializer: None }
  }

  /// Attaches a [`StreamSupervisor`] for stages that register stage actors or function references.
  #[must_use]
  pub fn with_supervisor(mut self, supervisor: StreamSupervisor) -> Self {
    self.supervisor = Some(supervisor);
    self
  }

  /// Attaches a [`StageTimerRegistry`] for timed stages.
  #[must_use]
  pub fn with_timers(mut self, timers: StageTimerRegistry) -> Self {
    self.timers = Some(timers);
    self
  }

  /// Attaches the materializer's default attributes, which every stage inherits beneath its own.
  #[must_use]
  pub(crate) fn with_defaults(mut self, defaults: Attributes) -> Self {
    self.defaults = Some(defaults);
    self
  }

  /// Attaches the materializer that runs this materialization.
  #[must_use]
  pub(crate) fn with_materializer(mut self, materializer: StreamMaterializer) -> Self {
    self.materializer = Some(materializer);
    self
  }

  /// Returns the materializer that runs this materialization (`MaterializationContext.materializer`).
  pub(crate) const fn materializer(&self) -> Option<&StreamMaterializer> {
    self.materializer.as_ref()
  }

  /// Returns the materializer's default attributes, if provided.
  pub(crate) const fn defaults(&self) -> Option<&Attributes> {
    self.defaults.as_ref()
  }

  /// Returns the materialization's [`StreamSupervisor`], if provided.
  #[must_use]
  pub const fn supervisor(&self) -> Option<&StreamSupervisor> {
    self.supervisor.as_ref()
  }

  /// Returns the materialization's [`StageTimerRegistry`], if provided.
  #[must_use]
  pub const fn timers(&self) -> Option<&StageTimerRegistry> {
    self.timers.as_ref()
  }
}
