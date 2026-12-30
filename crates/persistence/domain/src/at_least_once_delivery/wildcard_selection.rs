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

//! Which actor selections at-least-once delivery refuses (`AtLeastOnceDelivery.scala:293-301`).

/// Checks whether the UTF-8 path elements of an actor selection contain a `*`, the only wildcard that
/// Pekko refuses. The byte occurs in no character outside ASCII.
#[must_use]
pub const fn is_wildcard_selection(path_string: &[u8]) -> bool {
  let mut at = 0;
  while at < path_string.len() {
    if path_string[at] == b'*' {
      return true;
    }
    at += 1;
  }
  false
}
