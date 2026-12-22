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

//! `JsonFraming.objectScanner` (`JsonFraming.scala:68-108`).

use alloc::{boxed::Box, vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use super::{JsonObjectParser, PartialObjectError};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Emits each complete JSON object of a byte stream as one element.
pub struct JsonObjectScannerStage {
  maximum_object_length: i32,
  attributes: Attributes,
}

impl JsonObjectScannerStage {
  /// A scanner that fails on objects longer than `maximum_object_length` bytes.
  #[must_use]
  pub fn new(maximum_object_length: i32) -> Self {
    Self { maximum_object_length, attributes: Attributes::name("JsonFraming.objectScanner") }
  }
}

fn try_pop_buffer(parser: &mut JsonObjectParser, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  match parser.poll() {
    | Ok(Some(json)) => cx.push(OutletId::new(0), json).map_err(StreamError::from_protocol),
    | Ok(None) if cx.is_closed_in(InletId::new(0)) => {
      complete(parser, cx);
      Ok(())
    },
    | Ok(None) => cx.pull(InletId::new(0)).map_err(StreamError::from_protocol),
    | Err(error) => {
      cx.fail_stage(StreamError::from_error(error));
      Ok(())
    },
  }
}

fn complete(parser: &JsonObjectParser, cx: &mut StageContext<'_>) {
  if parser.can_complete() {
    cx.complete_stage();
  } else {
    cx.fail_stage(StreamError::from_error(PartialObjectError));
  }
}

struct ScannerInHandler {
  parser: SharedCore<JsonObjectParser>,
}

impl InHandler for ScannerInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.parser.run(|parser| {
      parser.offer(&chunk);
      try_pop_buffer(parser, cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.parser.run(|parser| match parser.poll() {
      | Ok(Some(json)) => cx.emit(OutletId::new(0), json).map_err(StreamError::from_protocol),
      | Ok(None) => {
        complete(parser, cx);
        Ok(())
      },
      | Err(error) => Err(StreamError::from_error(error)),
    })
  }
}

struct ScannerOutHandler {
  parser: SharedCore<JsonObjectParser>,
}

impl OutHandler for ScannerOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.parser.run(|parser| try_pop_buffer(parser, cx))
  }
}

impl FlowStage for JsonObjectScannerStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let parser = SharedCore::new(JsonObjectParser::new(self.maximum_object_length), "JsonFraming.objectScanner");
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("JsonFraming.objectScanner");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(ScannerInHandler { parser: parser.clone() }));
    logic.set_out_handler(0, Box::new(ScannerOutHandler { parser }));
    Ok((logic, NotUsed))
  }
}
