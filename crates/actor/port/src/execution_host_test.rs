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

//! Tests for the link name of the execution host.

use alloc::format;
#[test]
fn the_link_name_carries_the_crate_version() {
  let version = env!("CARGO_PKG_VERSION").replace('.', "_");
  let source = include_str!("execution_host.rs");
  let name = format!("\"__fraktor_actor_port_execution_host_v{version}\"");
  assert_eq!(source.matches(name.as_str()).count(), 2, "the declaration and the definition both name {name}");
}

#[test]
fn the_context_id_link_name_carries_the_crate_version() {
  let version = env!("CARGO_PKG_VERSION").replace('.', "_");
  let source = include_str!("execution_host.rs");
  let name = format!("\"__fraktor_actor_port_context_id_v{version}_number\"");
  assert_eq!(source.matches(name.as_str()).count(), 2, "the declaration and the definition both name {name}");
}

/// A host that only implements what every host must.
struct BareHost;

impl super::ExecutionHost for BareHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), super::PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: super::PanicPayload) -> ! {
    panic!("a bare host raises a panic of its own")
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

#[test]
fn a_host_without_a_clock_or_a_signal_answers_none_for_both() {
  use super::ExecutionHost;

  assert_eq!(BareHost.wait_time(), None);
  assert!(BareHost.new_wait_signal().is_none());
}

#[test]
fn bare_host_has_no_deadline_timer() {
  let host: &dyn super::ExecutionHost = &BareHost;
  assert!(host.deadline_timer().is_none());
}
