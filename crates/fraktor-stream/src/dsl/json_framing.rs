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

//! `scaladsl.JsonFraming` (`JsonFraming.scala:30-110`).

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{framing::JsonObjectScannerStage, operators::FlowStage, traversal::NotUsed};

/// JSON object framing.
pub struct JsonFraming;

impl JsonFraming {
  /// Emits each top-level JSON object, failing on objects longer than `maximum_object_length`
  /// (`JsonFraming.objectScanner`).
  #[must_use]
  pub fn object_scanner(maximum_object_length: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Arc::new(JsonObjectScannerStage::new(maximum_object_length))
  }
}
