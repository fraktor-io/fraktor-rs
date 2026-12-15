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

//! Cancellation strategy attribute (`Attributes.CancellationStrategy`, `Attributes.scala:459`).

use core::any::Any;

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;
use crate::kernel::stage::CancellationStrategy;

/// Attribute selecting the [`CancellationStrategy`] of the stages it applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancellationStrategyAttribute {
  strategy: CancellationStrategy,
}

impl CancellationStrategyAttribute {
  /// Creates the attribute for `strategy`.
  #[must_use]
  pub const fn new(strategy: CancellationStrategy) -> Self {
    Self { strategy }
  }

  /// Returns the configured strategy.
  #[must_use]
  pub const fn strategy(&self) -> CancellationStrategy {
    self.strategy
  }
}

impl Attribute for CancellationStrategyAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::CancellationStrategy
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
