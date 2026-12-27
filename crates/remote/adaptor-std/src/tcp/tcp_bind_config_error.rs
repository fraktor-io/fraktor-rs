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

//! The refusal of a value of the standard-library bind configuration.

use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

/// Why [`TcpBindConfig`](super::TcpBindConfig) refuses a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TcpBindConfigError {
  /// The list of accepted `tcp-magic` prefixes is empty (`ArterySettings.scala:123-124`).
  EmptyAcceptedMagic,
  /// The list of accepted protocol names is empty (`RemoteSettings.scala:219-222`).
  EmptyAcceptedProtocols,
  /// The list of accepted protocol names contains an empty name.
  BlankAcceptedProtocol,
}

impl Display for TcpBindConfigError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(match self {
      | Self::EmptyAcceptedMagic => "accepted tcp-magic list must not be empty",
      | Self::EmptyAcceptedProtocols => "accepted protocol list must not be empty",
      | Self::BlankAcceptedProtocol => "accepted protocol name must not be empty",
    })
  }
}

impl Error for TcpBindConfigError {}
