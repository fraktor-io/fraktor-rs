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

//! The error of a reply that is none of the protocol.

use core::error::Error;
use core::fmt;

/// A DNS client replied to a question with something else than an answer or a refusal.
///
/// Mirrors the `IllegalArgumentException` that the injector of `AsyncDnsResolver` makes for such a reply.
#[derive(Debug)]
pub(super) struct UnexpectedResponse {
  pub(super) type_name: &'static str,
}

impl fmt::Display for UnexpectedResponse {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Unexpected response of type {}", self.type_name)
  }
}

impl Error for UnexpectedResponse {}
