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

//! A source operator wired into a linear island by its outlet connection.

use alloc::boxed::Box;

use crate::kernel::{attributes::Attributes, stage::StageLogic};

/// A stage with one outlet and no inlet (`GraphStage[SourceShape[T]]`).
pub trait SourceStage: Send {
  /// Creates the stage logic wired to `out_conn` under `inherited` attributes.
  fn create_logic(self: Box<Self>, out_conn: usize, inherited: &Attributes) -> StageLogic;
}
