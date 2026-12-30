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

//! The subscription of one subscriber (`FanoutPublisherBridgeSubscription`, `FanoutPublisherBridgeStage.scala:171-184`).

use super::stage_input::StageInput;
use crate::kernel::{boundary::Subscription, error::StreamError, stage::callback::AsyncCallback};

/// Sends requests to the stage, which handles them in its actor.
pub(super) struct FanoutPublisherBridgeSubscription {
  reader: u64,
  inputs: AsyncCallback<StageInput>,
}

impl FanoutPublisherBridgeSubscription {
  pub(super) const fn new(reader: u64, inputs: AsyncCallback<StageInput>) -> Self {
    Self { reader, inputs }
  }
}

impl Subscription for FanoutPublisherBridgeSubscription {
  fn request(&self, elements: i64) -> Result<(), StreamError> {
    self.inputs.invoke(StageInput::Request { reader: self.reader, elements });
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.inputs.invoke(StageInput::Cancel { reader: self.reader });
    Ok(())
  }
}
