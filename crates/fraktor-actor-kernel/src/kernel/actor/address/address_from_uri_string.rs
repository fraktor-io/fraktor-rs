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

//! Parses addresses from their `protocol://system@host:port` string form.

use crate::kernel::actor::address::uri_parts::UriParts;
use fraktor_actor_kernel_domain::actor::Address;

/// Entry point for parsing an [`Address`] from a URI string.
#[derive(Clone, Copy, Debug, Default)]
pub struct AddressFromUriString;

impl AddressFromUriString {
  /// Parses an address, returning `None` when the string is not a valid address URI.
  pub fn try_apply(addr: &str) -> Option<Address> {
    UriParts::parse(addr).and_then(|parts| parts.address())
  }

  /// Parses an optional address string, returning `None` for `None` (Pekko `null`).
  pub fn try_apply_optional(addr: Option<&str>) -> Option<Address> {
    addr.and_then(Self::try_apply)
  }

  /// Parses an address.
  ///
  /// # Panics
  ///
  /// Panics when `addr` is not a valid address URI.
  pub fn apply(addr: &str) -> Address {
    match Self::try_apply(addr) {
      | Some(address) => address,
      | None => panic!("Malformed URL: {}", addr),
    }
  }
}
