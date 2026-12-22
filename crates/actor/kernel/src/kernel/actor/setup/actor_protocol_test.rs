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

//! Unit tests for [`ActorProtocol`].

use alloc::format;

use super::ActorProtocol;

#[test]
fn default_protocol_is_fraktor() {
  assert_eq!(ActorProtocol::default(), ActorProtocol::Fraktor);
  assert_eq!(ActorProtocol::Fraktor.as_str(), "fraktor");
  assert_eq!(format!("{}", ActorProtocol::Fraktor), "fraktor");
  assert_eq!(ActorProtocol::Fraktor.as_ref(), "fraktor");
}

#[test]
fn pekko_protocol_renders_as_pekko() {
  assert_eq!(ActorProtocol::Pekko.as_str(), "pekko");
  assert_eq!(format!("{}", ActorProtocol::Pekko), "pekko");
  assert_eq!(ActorProtocol::Pekko.as_ref(), "pekko");
  assert_ne!(ActorProtocol::Fraktor, ActorProtocol::Pekko);
}
