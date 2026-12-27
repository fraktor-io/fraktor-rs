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

//! Tests for the link name of the execution host, and for the context a binary
//! links with `define_execution_host!(Host)`.

use alloc::{format, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};

use crate::{define_execution_host, execution_context_id, ExecutionHost, PanicPayload};

#[test]
fn the_link_name_carries_the_crate_version() {
  let version = env!("CARGO_PKG_VERSION").replace('.', "_");
  let source = include_str!("execution_host.rs");
  let name = format!("\"__fraktor_actor_port_execution_host_v{version}_stack_trace\"");
  assert_eq!(source.matches(name.as_str()).count(), 2, "the declaration and the definition both name {name}");
}

/// The methods that `_stack_trace` in the link name stands for, in their order.
const METHODS_OF_STACK_TRACE: [&str; 14] = [
  "catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>",
  "resume(&self, payload: PanicPayload) -> !",
  "context_id(&self) -> Option<usize>",
  "is_context_live(&self, _context_id: usize) -> Option<bool>",
  "wait_time(&self) -> Option<Duration>",
  "new_wait_signal(&self) -> Option<Box<dyn WakeSignal>>",
  "new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>>",
  "write_standard_out(&self, _line: &str)",
  "write_standard_err(&self, _line: &str)",
  "random_u64(&self) -> u64",
  "wall_clock_millis(&self) -> Option<i64>",
  "current_thread_name(&self) -> Option<String>",
  "capture_stack_trace(&self) -> Option<Box<dyn Display + Send + Sync>>",
  "utc_offset_seconds(&self, _epoch_millis: i64) -> Option<i32>",
];

/// Two revisions of one version may meet in a binary, and a host answers through a
/// vtable whose slots follow the methods. Whoever changes a method here has to give
/// both symbols of `linked_execution_host` a new name as well (#2882).
#[test]
fn the_link_name_changes_with_the_methods_of_the_host() {
  let source = include_str!("execution_host.rs");
  let (_, host) = source.split_once("pub trait ExecutionHost: Send + Sync {").expect("the trait of the host");
  let (host, _) = host.split_once("\n}\n").expect("the end of the trait");
  let methods: Vec<&str> = host
    .lines()
    .filter_map(|line| line.strip_prefix("  fn "))
    .map(|method| method.trim_end_matches([';', '{', '}', ' ']))
    .collect();

  assert_eq!(methods, METHODS_OF_STACK_TRACE, "a new shape of the host needs a new link name");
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

impl ExecutionHost for BareHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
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
  assert_eq!(BareHost.wait_time(), None);
  assert!(BareHost.new_wait_signal().is_none());
}

#[test]
fn a_host_that_tracks_no_departure_answers_none_for_every_context() {
  for context in [0, 1, usize::MAX] {
    assert_eq!(BareHost.is_context_live(context), None);
  }
}

// The host of a `no_std` target keeps this default.
#[test]
fn a_host_that_cannot_walk_its_stack_captures_no_stack_trace() {
  assert!(BareHost.capture_stack_trace().is_none());
}

/// The contexts the test host names, one for each call, `None` after the last.
const CONTEXTS: [Option<usize>; 5] = [Some(0), Some(7), None, Some(usize::MAX), Some(usize::MAX - 1)];

/// How many times the test host named a context.
static NAMED: AtomicUsize = AtomicUsize::new(0);

/// The host this test binary links.
struct TestHost;

impl ExecutionHost for TestHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("the test host raises a panic of its own")
  }

  fn context_id(&self) -> Option<usize> {
    CONTEXTS.get(NAMED.fetch_add(1, Ordering::SeqCst)).copied().flatten()
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

// Gated here as well: the check of the host's definers reads this file on
// its own, and only a test may define a host in this crate (#999).
#[cfg(test)]
define_execution_host!(TestHost);

// The linked question answers with one number (#2379): every context the host
// names comes through, and `usize::MAX` names none, as the port says.
#[test]
fn the_linked_context_is_the_hosts_and_usize_max_names_none() {
  let linked = CONTEXTS.map(|_| execution_context_id());

  assert_eq!(linked, [Some(0), Some(7), None, None, Some(usize::MAX - 1)]);
}
