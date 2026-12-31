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

//! Tests for the link names of the execution host, and for the context a binary
//! links with `define_execution_host!(Host)`.

use alloc::{format, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};

use crate::{define_execution_host, execution_context_id, ExecutionHost, PanicPayload};

/// The ABI tag that every link name of the port carries. It goes up by one with every
/// change of the ABI, whatever the version of the crate is, and is never used twice.
const ABI_TAG: &str = "abi_v5";

/// The values of the attributes `attribute = "..."` in `source`, in their order.
fn names<'a>(source: &'a str, attribute: &str) -> Vec<&'a str> {
  let start = format!("#[{attribute} = \"");
  source.lines().filter_map(|line| line.trim_start().strip_prefix(start.as_str())?.strip_suffix("\"]")).collect()
}

/// Whether `name` carries a crate version, as the names before the ABI tag did
/// (`v0_0_0`, `v0_1_0`, `v0_2_0`).
fn carries_a_crate_version(name: &str) -> bool {
  let numbers = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
  let parts: Vec<&str> = name.split('_').collect();
  parts
    .windows(3)
    .any(|parts| parts[0].strip_prefix('v').is_some_and(numbers) && numbers(parts[1]) && numbers(parts[2]))
}

#[test]
fn the_link_names_carry_the_abi_tag_and_no_crate_version() {
  let source = include_str!("execution_host.rs");
  let expected = [
    format!("__fraktor_actor_port_execution_host_{ABI_TAG}_stack_trace"),
    format!("__fraktor_actor_port_context_id_{ABI_TAG}_number"),
  ];

  assert_eq!(names(source, "link_name"), expected, "the names the kernel calls");
  assert_eq!(names(source, "export_name"), expected, "the names a host defines");
  for name in &expected {
    assert!(!carries_a_crate_version(name), "{name} follows the version of the crate");
  }
}

#[test]
fn every_name_from_before_the_abi_tag_carries_a_crate_version() {
  for name in [
    "__fraktor_actor_port_execution_host_v0_0_0",
    "__fraktor_actor_port_execution_host_v0_1_0",
    "__fraktor_actor_port_execution_host_v0_2_0",
    "__fraktor_actor_port_execution_host_v0_2_0_context_life",
    "__fraktor_actor_port_execution_host_v0_2_0_stack_trace",
    "__fraktor_actor_port_context_id_v0_2_0",
    "__fraktor_actor_port_context_id_v0_2_0_number",
  ] {
    assert!(carries_a_crate_version(name), "{name}");
  }
}

/// The methods of [`ExecutionHost`] that [`ABI_TAG`] stands for, in their order.
const METHODS_OF_THE_HOST: [&str; 16] = [
  "catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>",
  "resume(&self, payload: PanicPayload) -> !",
  "context_id(&self) -> Option<usize>",
  "unique_context_id(&self) -> Option<UniqueContextId>",
  "is_context_live(&self, _context_id: usize) -> Option<bool>",
  "caller_may_block(&self) -> Option<bool>",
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

/// The methods of the signals that a host hands out, which [`ABI_TAG`] stands for too.
const METHODS_OF_THE_WAKE_SIGNAL: [&str; 3] = [
  "notify(&self)",
  "wait(&self, max: Duration) -> bool",
  "wait_timeout(&self, _limit: Duration) -> Result<WaitOutcome, CannotBlock>",
];
const METHODS_OF_THE_COMPLETION_SIGNAL: [&str; 2] = ["notify(&self)", "wait(&self)"];

/// The methods of the trait that `declaration` opens in `source`, in their order.
fn methods<'a>(source: &'a str, declaration: &str) -> Vec<&'a str> {
  let (_, body) = source.split_once(declaration).expect("the declaration of the trait");
  let (body, _) = body.split_once("\n}\n").expect("the end of the trait");
  body
    .lines()
    .filter_map(|line| line.strip_prefix("  fn "))
    .map(|method| method.trim_end_matches([';', '{', '}', ' ']))
    .collect()
}

/// Two revisions of the port may meet in a binary, and a host answers through vtables
/// whose slots follow the methods. Whoever changes a method here has to raise
/// [`ABI_TAG`] and the four names as well (#2882).
#[test]
fn the_abi_tag_changes_with_the_methods_of_the_host() {
  let host = methods(include_str!("execution_host.rs"), "pub trait ExecutionHost: Send + Sync {");
  let wake = methods(include_str!("wake_signal.rs"), "pub trait WakeSignal: Send + Sync {");
  let completion = methods(include_str!("completion_signal.rs"), "pub trait CompletionSignal: Send + Sync {");

  assert_eq!(host, METHODS_OF_THE_HOST, "a new shape of the host needs a new ABI tag");
  assert_eq!(wake, METHODS_OF_THE_WAKE_SIGNAL, "a new shape of the wake signal needs a new ABI tag");
  assert_eq!(completion, METHODS_OF_THE_COMPLETION_SIGNAL, "a new shape of the completion signal needs a new ABI tag");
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
fn a_host_that_controls_no_thread_does_not_say_whether_the_caller_may_block() {
  assert_eq!(BareHost.caller_may_block(), None);
}

#[test]
fn a_host_that_tracks_no_departure_answers_none_for_every_context() {
  for context in [0, 1, usize::MAX] {
    assert_eq!(BareHost.is_context_live(context), None);
  }
}

/// A name alone proves nothing, whatever a host says.
#[test]
fn a_host_that_does_not_vouch_for_its_names_proves_no_context() {
  assert_eq!(BareHost.unique_context_id(), None);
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
