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

//! Unit tests for [`RecordTypeCode`](super::RecordTypeCode).

use super::RecordTypeCode;
use crate::kernel::io::dns::RecordType;

#[test]
fn a_code_keeps_its_value() {
  assert_eq!(RecordTypeCode::new(99).value(), 99);
}

#[test]
fn a_registered_code_has_its_record_type() {
  assert_eq!(RecordTypeCode::new(28).record_type(), Some(RecordType::AAAA));
}

#[test]
fn an_unregistered_code_has_no_record_type() {
  assert_eq!(RecordTypeCode::new(99).record_type(), None);
}

#[test]
fn a_record_type_converts_to_its_code() {
  assert_eq!(RecordTypeCode::from(RecordType::SRV), RecordTypeCode::new(33));
}
