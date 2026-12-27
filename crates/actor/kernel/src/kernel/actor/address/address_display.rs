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

//! URI formatting for actor system addresses.

use alloc::string::String;
use core::fmt;

use fraktor_actor_kernel_domain::actor::Address;

/// Formats a borrowed address as `protocol://system[@host][:port]`.
pub struct AddressDisplay<'a> {
  address: &'a Address,
}

impl<'a> AddressDisplay<'a> {
  /// Borrows the address to format.
  pub const fn new(address: &'a Address) -> Self {
    Self { address }
  }

  /// Formats `system[@host][:port]`.
  ///
  /// # Panics
  ///
  /// Panics if writing to the [`String`] fails, which it never does.
  pub fn host_port(&self) -> String {
    let mut rendered = String::new();
    self.write_host_port(&mut rendered).expect("writing to a String cannot fail");
    rendered
  }

  fn write_host_port(&self, writer: &mut impl fmt::Write) -> fmt::Result {
    writer.write_str(self.address.system())?;
    if let Some(host) = self.address.host() {
      write!(writer, "@{host}")?;
    }
    if let Some(port) = self.address.port() {
      write!(writer, ":{port}")?;
    }
    Ok(())
  }
}

impl fmt::Display for AddressDisplay<'_> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}://", self.address.protocol())?;
    self.write_host_port(formatter)
  }
}
