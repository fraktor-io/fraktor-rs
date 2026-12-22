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

//! Unit tests for [`RecordClassCode`](super::RecordClassCode).

use super::RecordClassCode;
use crate::kernel::io::dns::RecordClass;

#[test]
fn a_code_keeps_its_value() {
  assert_eq!(RecordClassCode::new(4).value(), 4);
}

#[test]
fn a_record_class_converts_to_its_code() {
  assert_eq!(RecordClassCode::from(RecordClass::IN), RecordClassCode::new(1));
}
