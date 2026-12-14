// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed payload message used in the typed `EventStream` example.

/// Sample typed message observed through `DeadLetter`, `Dropped`, and `UnhandledMessage`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DemoMessage(pub String);

impl DemoMessage {
  /// Creates a new [`DemoMessage`] carrying `text`.
  #[must_use]
  pub fn new(text: impl Into<String>) -> Self {
    Self(text.into())
  }

  /// Returns the text payload.
  #[must_use]
  pub fn text(&self) -> &str {
    &self.0
  }
}
