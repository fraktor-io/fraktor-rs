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

//! Inbound observer dispatch (Control.scala:150-157).

/// Destination of a message entering the inbound junction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundControlAction {
  /// Notify every attached observer.
  NotifyObservers,
  /// Consume the control without using downstream demand.
  DropUnobservedControl,
  /// Pass a regular message to the outlet.
  ForwardToNextStage,
}
