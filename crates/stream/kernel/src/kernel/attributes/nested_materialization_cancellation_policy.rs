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

//! What an early cancellation does to a nested flow that is not materialized yet
//! (`Attributes.NestedMaterializationCancellationPolicy`, `Attributes.scala:634-670`).

use core::{any::Any, fmt};

use fraktor_stream_kernel_domain::substream::NestedCancelPolicy;

use super::Attribute;

/// Tells a stage that materializes a nested flow late, such as
/// [`FlatMapPrefixStage`](crate::kernel::substream::prefix_and_tail::FlatMapPrefixStage), what to do
/// when its downstream cancels before that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NestedMaterializationCancellationPolicy {
  policy: NestedCancelPolicy,
}

impl NestedMaterializationCancellationPolicy {
  /// The default policy, [`EAGER_CANCELLATION`](Self::EAGER_CANCELLATION).
  pub const DEFAULT: Self = Self::EAGER_CANCELLATION;
  /// Cancels the stage at once, without materializing the nested flow.
  pub const EAGER_CANCELLATION: Self = Self { policy: NestedCancelPolicy::EagerCancellation };
  /// Holds the cancellation back until the nested flow is materialized, and cancels that flow then.
  pub const PROPAGATE_TO_NESTED: Self = Self { policy: NestedCancelPolicy::PropagateToNested };

  /// Returns whether the nested flow gets the cancellation.
  #[must_use]
  pub const fn propagate_to_nested_materialization(&self) -> bool {
    matches!(self.policy, NestedCancelPolicy::PropagateToNested)
  }
}

impl Default for NestedMaterializationCancellationPolicy {
  fn default() -> Self {
    Self::DEFAULT
  }
}

impl From<NestedMaterializationCancellationPolicy> for NestedCancelPolicy {
  fn from(attribute: NestedMaterializationCancellationPolicy) -> Self {
    attribute.policy
  }
}

impl fmt::Display for NestedMaterializationCancellationPolicy {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self.policy {
      | NestedCancelPolicy::EagerCancellation => "EagerCancellation",
      | NestedCancelPolicy::PropagateToNested => "PropagateToNested",
    })
  }
}

impl Attribute for NestedMaterializationCancellationPolicy {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
