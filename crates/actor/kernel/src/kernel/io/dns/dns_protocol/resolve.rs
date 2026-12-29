// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A request for the records of a name.

use alloc::string::String;

use super::RequestType;

/// Asks for the records of a name.
///
/// Mirrors `DnsProtocol.Resolve`. A name together with a request type is also what the DNS cache keeps an
/// answer under, so the names are compared as they are written.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Resolve {
  name: String,
  request_type: RequestType,
}

impl Resolve {
  /// Asks for the IPv4 and the IPv6 addresses of `name`.
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self {
    Self::with_request_type(name, RequestType::Ip { ipv4: true, ipv6: true })
  }

  /// Asks for the records of `name` that `request_type` names.
  #[must_use]
  pub fn with_request_type(name: impl Into<String>, request_type: RequestType) -> Self {
    Self { name: name.into(), request_type }
  }

  /// Returns the name asked about.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the records asked for.
  #[must_use]
  pub const fn request_type(&self) -> RequestType {
    self.request_type
  }
}
