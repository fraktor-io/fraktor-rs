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

//! The error of a name that is written like an address and is none.

use alloc::string::{String, ToString};
use core::error::Error;
use core::fmt;

/// A name is written like an address and is none, such as `256.1.1.1`, or its zone names no network interface
/// of the host that can have the address, such as `fe80::1%nosuch`. No name server is asked for it.
///
/// Mirrors the `UnknownHostException` that the askers of `AsyncDnsResolver` get for such a name, and that
/// differs from the [`ResolveFailed`](super::ResolveFailed) of a name that the name servers do not resolve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownHost {
  name: String,
}

impl UnknownHost {
  pub(super) fn new(name: &str) -> Self {
    Self { name: name.to_string() }
  }
}

impl fmt::Display for UnknownHost {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{} is not a valid address", self.name)
  }
}

impl Error for UnknownHost {}
