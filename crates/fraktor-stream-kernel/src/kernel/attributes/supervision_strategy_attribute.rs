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

//! Supervision strategy attribute (`ActorAttributes.SupervisionStrategy`, `ActorAttributes.scala`).

use core::{any::Any, fmt};

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;
use crate::kernel::supervision::SupervisionDecider;

/// Attribute carrying the [`SupervisionDecider`] used by supervised operators.
#[derive(Clone)]
pub struct SupervisionStrategyAttribute {
  decider: SupervisionDecider,
}

impl SupervisionStrategyAttribute {
  /// Creates the attribute for `decider`.
  #[must_use]
  pub const fn new(decider: SupervisionDecider) -> Self {
    Self { decider }
  }

  /// Returns the configured decider.
  #[must_use]
  pub const fn decider(&self) -> &SupervisionDecider {
    &self.decider
  }
}

impl fmt::Debug for SupervisionStrategyAttribute {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("SupervisionStrategyAttribute")
  }
}

impl Attribute for SupervisionStrategyAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::SupervisionStrategy
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
