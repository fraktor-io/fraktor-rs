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

//! The records that a name server sent for a question.

use alloc::vec::Vec;

use crate::kernel::io::dns::dns_resource_records::ResourceRecord;

/// The answer of a DNS client to a [`DnsQuestion`](super::DnsQuestion).
///
/// Mirrors `DnsClient.Answer`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
  id: i16,
  records: Vec<ResourceRecord>,
  additional_records: Vec<ResourceRecord>,
}

impl Answer {
  /// Answers the question with `id` by `records` and no additional ones.
  #[must_use]
  pub const fn new(id: i16, records: Vec<ResourceRecord>) -> Self {
    Self { id, records, additional_records: Vec::new() }
  }

  /// Returns this answer with `additional_records`, which relate to the question and do not answer it.
  #[must_use]
  pub fn with_additional_records(mut self, additional_records: Vec<ResourceRecord>) -> Self {
    self.additional_records = additional_records;
    self
  }

  /// Returns the id of the question.
  #[must_use]
  pub const fn id(&self) -> i16 {
    self.id
  }

  /// Returns the records that answer the question.
  #[must_use]
  pub fn records(&self) -> &[ResourceRecord] {
    &self.records
  }

  /// Returns the records that relate to the question and do not answer it.
  #[must_use]
  pub fn additional_records(&self) -> &[ResourceRecord] {
    &self.additional_records
  }
}
