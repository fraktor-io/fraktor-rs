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

//! The protocol of the TLS engines (`protocol`, `reference.conf:1223-1224`).

use super::SettingName;

/// A protocol that the engines may speak. It is the only one that they do (`ConfigSSLEngineProvider.scala:165`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsProtocol {
  /// `TLSv1.2`.
  Tls12,
  /// `TLSv1.3`, the default.
  Tls13,
}

impl TlsProtocol {
  /// The protocol called `name`, or `None` when no engine speaks one of that name.
  #[must_use]
  pub const fn of(name: SettingName<'_>) -> Option<Self> {
    if name.is(b"TLSv1.3") {
      Some(Self::Tls13)
    } else if name.is(b"TLSv1.2") {
      Some(Self::Tls12)
    } else {
      None
    }
  }
}
