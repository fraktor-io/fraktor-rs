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

//! Context passed to `create_logic_and_materialized_value` during materialization.

use super::MaterializationEnv;
use crate::kernel::attributes::Attributes;

/// Inherited attributes and materialization environment available when creating stage logic.
pub struct CreateContext<'a> {
  inherited: &'a Attributes,
  env: &'a MaterializationEnv,
  stage_id: Option<usize>,
}

impl<'a> CreateContext<'a> {
  /// Builds a context from `inherited` attributes and `env`.
  #[must_use]
  pub const fn new(inherited: &'a Attributes, env: &'a MaterializationEnv) -> Self {
    Self { inherited, env, stage_id: None }
  }

  /// Attaches the stage's local index inside its island interpreter for timer registration.
  #[must_use]
  pub(crate) const fn with_stage_id(mut self, stage_id: usize) -> Self {
    self.stage_id = Some(stage_id);
    self
  }

  /// Returns the attributes inherited from enclosing blueprints.
  #[must_use]
  pub const fn inherited(&self) -> &'a Attributes {
    self.inherited
  }

  /// Returns the per-materialization environment.
  #[must_use]
  pub const fn env(&self) -> &'a MaterializationEnv {
    self.env
  }

  /// Returns the stage's local index inside its island interpreter, when assigned.
  #[must_use]
  pub(crate) const fn stage_id(&self) -> Option<usize> {
    self.stage_id
  }

  /// Derives a context with different `inherited` attributes and the same environment.
  #[must_use]
  pub const fn with_inherited<'b>(&self, inherited: &'b Attributes) -> CreateContext<'b>
  where
    'a: 'b,
  {
    CreateContext { inherited, env: self.env, stage_id: self.stage_id }
  }
}
