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

//! Validity of persistence identifiers.

/// Checks that a UTF-8 name holds more than spaces and control characters. The bytes of
/// a character outside ASCII are all above the space.
#[must_use]
pub const fn is_persistence_id(name: &[u8]) -> bool {
  let mut at = 0;
  while at < name.len() {
    if name[at] > b' ' {
      return true;
    }
    at += 1;
  }
  false
}
