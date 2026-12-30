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

/// Which records of a name a question asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuestionKind {
  /// The IPv4 addresses.
  Ipv4,
  /// The IPv6 addresses.
  Ipv6,
  /// The service locations.
  Srv,
}

impl QuestionKind {
  /// Selects the questions of an address request in the order of the two futures in `resolvedFut`.
  #[must_use]
  pub const fn addresses(ipv4: bool, ipv6: bool) -> (Option<Self>, Option<Self>) {
    (if ipv4 { Some(Self::Ipv4) } else { None }, if ipv6 { Some(Self::Ipv6) } else { None })
  }
}
