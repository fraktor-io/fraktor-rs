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

//! Linear operator blueprint creating a one-in/one-out [`StageLogic`]
//! (`GraphStage[FlowShape]`, `GraphStage.scala`).

use alloc::boxed::Box;

use crate::kernel::{attributes::Attributes, stage::StageLogic};

/// A one-in/one-out operator that creates its [`StageLogic`] at materialization
/// (`GraphStage.createLogic(inheritedAttributes)`).
pub trait FlowStage: Send {
  /// Creates the stage logic wired to `in_conn` and `out_conn` under `inherited` attributes.
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic;
}
