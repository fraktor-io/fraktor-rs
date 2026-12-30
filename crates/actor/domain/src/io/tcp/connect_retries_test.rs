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

//! Unit tests for [`ConnectRetries`](super::ConnectRetries).

use crate::io::tcp::ConnectRetries;

#[test]
fn an_attempt_fails_when_no_retry_is_left() {
  let mut retries = ConnectRetries::new(2);
  assert_eq!([(); 4].map(|()| retries.retry()), [true, true, false, false]);
}
