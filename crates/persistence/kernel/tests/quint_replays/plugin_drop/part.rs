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

//! What the user gives to the plugins of a system.

use serde::{Deserialize, Serialize};

/// A part of what the user gives. Each of its values has a drop that panics.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Part {
  /// The factories of the actors of two plugins.
  PluginFactories,
  /// The factories of the event adapters of the journal.
  AdapterFactories,
  /// The event adapters that those factories made.
  Adapters,
  /// The response of the default overflow strategy.
  Response,
  /// The factories of two durable state stores.
  StoreFactories,
  /// The durable state stores that those factories made.
  Stores,
  /// The behavior of a persistent actor and the response of its own overflow strategy.
  Member,
}

impl Part {
  pub(super) const ALL: [Self; 7] = [
    Self::PluginFactories,
    Self::AdapterFactories,
    Self::Adapters,
    Self::Response,
    Self::StoreFactories,
    Self::Stores,
    Self::Member,
  ];

  /// How many values the plugins of the test have of this part.
  pub(super) const fn count(self) -> usize {
    match self {
      | Self::Response => 1,
      | _ => 2,
    }
  }
}
