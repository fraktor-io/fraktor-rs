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

//! An emission that waits for the demand of its outlet (`Emitting`, `GraphStage.scala:1278-1375`).

use alloc::boxed::Box;
use core::any::Any;

use super::StageContext;
use crate::kernel::error::StreamError;

type Element = Box<dyn Any + Send>;
type Rest = Box<dyn Iterator<Item = Element> + Send>;
type AndThen = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;

/// The elements of one `emit` or `emit_multiple` call that are not pushed yet.
pub(crate) struct Emission {
  pub(crate) next: Element,
  /// The elements behind `next` (`EmittingIterator`).
  pub(crate) rest: Option<Rest>,
  /// Runs once the last element is pushed (`andThen`).
  pub(crate) and_then: Option<AndThen>,
}

impl Emission {
  pub(crate) fn single(element: Element) -> Self {
    Self { next: element, rest: None, and_then: None }
  }

  pub(crate) fn with_rest(self, rest: Rest) -> Self {
    Self { rest: Some(rest), ..self }
  }

  pub(crate) fn with_and_then(self, and_then: AndThen) -> Self {
    Self { and_then: Some(and_then), ..self }
  }
}
