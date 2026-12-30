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

//! Reusable `Source.never` (`GraphStages.scala:478-491`).

use alloc::{boxed::Box, vec, vec::Vec};

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::SourceStage,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// A source that never emits, never completes, and never fails. Only a cancellation stops it.
#[derive(Clone, Copy, Debug, Default)]
pub struct NeverSource;

struct NeverOutHandler;

impl OutHandler for NeverOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl SourceStage for NeverSource {
  type Mat = NotUsed;

  /// `DefaultAttributes.neverSource` (`Stages.scala:136`).
  fn initial_attributes(&self) -> Attributes {
    Attributes::name("neverSource")
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("neverSource");
    logic.set_attributes(cx.inherited());
    logic.set_out_handler(0, Box::new(NeverOutHandler));
    Ok((logic, NotUsed))
  }
}
