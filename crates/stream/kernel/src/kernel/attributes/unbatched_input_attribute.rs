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

//! Sender batching opt-out for an asynchronous input (`ActorGraphInterpreter.scala:60-61`).

use core::any::Any;

use super::Attribute;

/// Sends elements to this input before later signals on other ports, even within one turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnbatchedInputAttribute;

impl Attribute for UnbatchedInputAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }
}
