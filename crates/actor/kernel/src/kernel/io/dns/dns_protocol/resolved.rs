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

//! The records that were found for a name.

use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::io::dns::dns_resource_records::ResourceRecord;

/// The answer to a [`Resolve`](super::Resolve).
///
/// Mirrors `DnsProtocol.Resolved`. Its `address()` chooses between IPv4 and IPv6 by a JVM system
/// property and is not here yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
  name: String,
  records: Vec<ResourceRecord>,
  additional_records: Vec<ResourceRecord>,
}

impl Resolved {
  /// Returns the answer for `name` with `records` and no additional ones.
  #[must_use]
  pub fn new(name: impl Into<String>, records: Vec<ResourceRecord>) -> Self {
    Self { name: name.into(), records, additional_records: Vec::new() }
  }

  /// Returns this answer with `additional_records`, which relate to the request and do not answer it, such
  /// as the addresses of the targets of an SRV record.
  #[must_use]
  pub fn with_additional_records(mut self, additional_records: Vec<ResourceRecord>) -> Self {
    self.additional_records = additional_records;
    self
  }

  /// Returns the name of the records.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the records that answer the request.
  #[must_use]
  pub fn records(&self) -> &[ResourceRecord] {
    &self.records
  }

  /// Returns the records that relate to the request and do not answer it.
  #[must_use]
  pub fn additional_records(&self) -> &[ResourceRecord] {
    &self.additional_records
  }
}
