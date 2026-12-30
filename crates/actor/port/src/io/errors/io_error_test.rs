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

//! Unit tests for [`IoError`](super::IoError).

use alloc::string::ToString;

use super::{IoError, IoErrorKind, IoPhase};

#[test]
fn an_error_names_what_failed_and_why() {
  let bare = IoError::new(IoErrorKind::AddressInUse, IoPhase::Bind);
  assert_eq!(bare.to_string(), "bind failed: address in use");
  assert_eq!((bare.os_code(), bare.description()), (None, None));

  let full = bare.clone().with_os_code(48).with_description("Address already in use");
  assert_eq!(full.to_string(), "bind failed: address in use: Address already in use (os error 48)");
  assert_eq!((full.kind(), full.phase()), (bare.kind(), bare.phase()));
  assert_eq!((full.os_code(), full.description()), (Some(48), Some("Address already in use")));
}
