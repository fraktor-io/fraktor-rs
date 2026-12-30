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

//! Unit tests for [`ActorPathParts`](super::ActorPathParts).

use super::ActorPathParts;
use crate::actor::actor_path::ActorPathAddressDecision::{KeepOwnAddress, ReplaceAddress};

const IGNORE: ActorPathParts<'static> = ActorPathParts::ignore();

#[test]
fn the_ignore_path_keeps_its_address() {
  let written = ActorPathParts {
    depth: 1,
    name: "ignore",
    root_name: "/",
    protocol: "fraktor",
    system: "local",
    host: None,
    port: None,
  };
  assert!(written.is_ignore_path());
  assert_eq!(written.address_decision(), KeepOwnAddress);
}

#[test]
fn one_other_part_makes_another_path() {
  let near_misses = [
    ActorPathParts { depth: 0, ..IGNORE },
    ActorPathParts { depth: 2, ..IGNORE },
    ActorPathParts { depth: usize::MAX, ..IGNORE },
    ActorPathParts { name: "", ..IGNORE },
    ActorPathParts { name: "Ignore", ..IGNORE },
    ActorPathParts { name: "ignored", ..IGNORE },
    ActorPathParts { root_name: "", ..IGNORE },
    ActorPathParts { protocol: "pekko", ..IGNORE },
    ActorPathParts { protocol: "", ..IGNORE },
    ActorPathParts { system: "locale", ..IGNORE },
    ActorPathParts { system: "", ..IGNORE },
    ActorPathParts { port: Some(0), ..IGNORE },
    ActorPathParts { port: Some(u16::MAX), ..IGNORE },
  ];
  for (index, parts) in near_misses.iter().enumerate() {
    assert!(!parts.is_ignore_path(), "case {index}");
    assert_eq!(parts.address_decision(), ReplaceAddress, "case {index}");
  }
}

#[test]
fn a_host_keeps_the_address_of_every_path() {
  for depth in [0, 1, 2, usize::MAX] {
    for name in ["/", "ignore", "a"] {
      for host in ["", "127.0.0.1"] {
        for port in [None, Some(0), Some(2552)] {
          let parts = ActorPathParts { depth, name, host: Some(host), port, ..IGNORE };
          assert!(!parts.is_ignore_path(), "{depth} {name} {host} {port:?}");
          assert_eq!(parts.address_decision(), KeepOwnAddress, "{depth} {name} {host} {port:?}");
        }
      }
    }
  }
}
