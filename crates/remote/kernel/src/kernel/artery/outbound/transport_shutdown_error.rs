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

//! The signal that ends every stream of a transport (`ShutdownSignal`, `ArteryTransport.scala:1028`).

use core::{error::Error, fmt};

/// The transport has shut down. A stream that it ends does not start again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportShutdownError;

impl fmt::Display for TransportShutdownError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("the transport has shut down")
  }
}

impl Error for TransportShutdownError {}
