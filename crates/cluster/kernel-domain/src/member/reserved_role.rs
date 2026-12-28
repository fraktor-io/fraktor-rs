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

use super::Roles;

/// Whether the UTF-8 bytes of a role start with [`Roles::DATA_CENTER_PREFIX`], which only the role of the data
/// center may do (`ClusterSettings.scala:163-169`).
pub(super) const fn is_reserved(role: &[u8]) -> bool {
  role.len() >= 3 && role[0] == b'd' && role[1] == b'c' && role[2] == b'-'
}

// The bytes above are the ones of the prefix: nothing else of three bytes is reserved.
const _: () = assert!(Roles::DATA_CENTER_PREFIX.len() == 3 && is_reserved(Roles::DATA_CENTER_PREFIX.as_bytes()));
