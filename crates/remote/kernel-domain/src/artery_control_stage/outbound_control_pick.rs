// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Outbound arbitration (Control.scala:220-242).

/// Source of the next element when the outlet has demand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundControlPick {
  /// Drain the existing queue before accepting a fresh element.
  EmitControl,
  /// Forward the element offered on the inlet.
  EmitSysMsg,
  /// Keep the outlet available for either producer.
  Wait,
}
