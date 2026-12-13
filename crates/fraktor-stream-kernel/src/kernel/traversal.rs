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

//! Traversal builder, materialized-value stack VM, and island slot tracking (#1888).

mod island_tracking;
mod keep;
mod mat_value;
mod not_used;
mod traversal_builder;
mod traversal_plan;
mod traversal_step;

pub use island_tracking::IslandTracking;
pub use keep::Keep;
pub use mat_value::MatValue;
pub use not_used::NotUsed;
pub use traversal_builder::TraversalBuilder;
pub use traversal_plan::Traversal;
pub use traversal_step::TraversalStep;
