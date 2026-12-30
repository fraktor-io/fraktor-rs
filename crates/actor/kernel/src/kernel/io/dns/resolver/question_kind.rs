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

//! The kinds of questions.

use alloc::string::String;

use crate::kernel::io::dns::client::DnsQuestion;

/// Which records of a name a question asks for.
#[derive(Clone, Copy)]
pub(super) enum QuestionKind {
  /// The IPv4 addresses.
  Ipv4,
  /// The IPv6 addresses.
  Ipv6,
  /// The service locations.
  Srv,
}

impl QuestionKind {
  /// Returns the question of this kind about `name`.
  pub(super) const fn question(self, id: i16, name: String) -> DnsQuestion {
    match self {
      | Self::Ipv4 => DnsQuestion::Question4 { id, name },
      | Self::Ipv6 => DnsQuestion::Question6 { id, name },
      | Self::Srv => DnsQuestion::Srv { id, name },
    }
  }
}
