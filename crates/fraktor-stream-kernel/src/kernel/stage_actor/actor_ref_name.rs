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

//! The actor name a stage derives from its `Attributes.Name` (`Attributes.nameForActorRef`,
//! `Attributes.scala:244-246`).

use alloc::string::String;
use core::fmt::Write;

/// Encodes a stage name for an actor path the way `java.net.URLEncoder` does with UTF-8.
pub struct ActorRefName;

impl ActorRefName {
  /// Returns `name` URL-encoded, or `default` when the stage has no name.
  #[must_use]
  pub fn for_actor_ref(name: Option<&str>, default: &str) -> String {
    match name {
      | Some(name) => Self::encode(name),
      | None => String::from(default),
    }
  }

  fn encode(name: &str) -> String {
    let mut encoded = String::with_capacity(name.len());
    for byte in name.bytes() {
      match byte {
        | b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => encoded.push(char::from(byte)),
        | b' ' => encoded.push('+'),
        | other => {
          let _written = write!(encoded, "%{other:02X}");
        },
      }
    }
    encoded
  }
}
