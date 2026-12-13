// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Delivery of an offered or pending user message on a completed outbound lane.

/// What to do with a message taken from the inlet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputDisposition {
  /// The outlet still has demand for the user message.
  Deliver,
  /// A handshake request used the demand; keep the message for the next pull.
  Retain,
}
