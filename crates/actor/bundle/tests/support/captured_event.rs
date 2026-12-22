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

use tracing_core::metadata::Level;

/// One `tracing` event as the capture saw it.
#[derive(Clone, Debug)]
pub struct CapturedEvent {
  pub level: Level,
  pub target: String,
  pub fields: Vec<(String, String)>,
}

impl CapturedEvent {
  /// Returns the value of the first field named `name`.
  pub fn field(&self, name: &str) -> Option<&str> {
    self.fields.iter().find(|(field, _)| field == name).map(|(_, value)| value.as_str())
  }

  /// Returns the names of the fields in their order.
  pub fn names(&self) -> Vec<&str> {
    self.fields.iter().map(|(name, _)| name.as_str()).collect()
  }
}
