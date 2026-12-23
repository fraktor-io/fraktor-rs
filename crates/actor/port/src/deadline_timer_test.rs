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

//! Tests for the link name of the deadline timer,
//! and for the timer and the context a binary links with
//! `define_execution_host!(Host, deadlines)`.

use alloc::boxed::Box;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;

use super::{deadline_timer, DeadlineDecision, DeadlineJob, DeadlineTimer};
use crate::{execution_context_id, ExecutionHost, PanicPayload};

use crate::define_execution_host;
use alloc::format;
use alloc::sync::Arc;
#[test]
fn the_deadline_link_name_carries_the_crate_version() {
  let version = env!("CARGO_PKG_VERSION").replace('.', "_");
  let name = format!("\"__fraktor_actor_port_deadline_timer_v{version}\"");
  assert_eq!(include_str!("deadline_timer.rs").matches(name.as_str()).count(), 1, "the declaration names {name}");
  assert_eq!(include_str!("execution_host.rs").matches(name.as_str()).count(), 1, "the definition names {name}");
}

/// How many times the test host's timer ran a decision.
static DECIDED: AtomicUsize = AtomicUsize::new(0);

/// The contexts the test host names, one for each call, `None` after the last.
const CONTEXTS: [Option<usize>; 5] = [Some(0), Some(7), None, Some(usize::MAX), Some(usize::MAX - 1)];

/// How many times the test host named a context.
static NAMED: AtomicUsize = AtomicUsize::new(0);

/// A host whose timer runs the decision at once, on the caller.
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

impl DeadlineTimer for TestHost {
  fn schedule_after(&self, _delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    DECIDED.fetch_add(1, Ordering::SeqCst);
    if let Some(delivery) = decide() {
      delivery();
    }
    Box::new(|| {})
  }
}

// Gated here as well: the check of the host's definers reads this file on
// its own, and only a test may define a host in this crate (#999).
#[cfg(test)]
define_execution_host!(TestHost, deadlines);

#[test]
fn one_invocation_links_a_timer_whose_marker_matches_the_host() {
  let delivered = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&delivered);
  let before = DECIDED.load(Ordering::SeqCst);

  let stop = deadline_timer().schedule_after(
    Duration::ZERO,
    Box::new(move || {
      Some(Box::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
      }) as DeadlineJob)
    }),
  );
  stop();

  assert_eq!(DECIDED.load(Ordering::SeqCst), before + 1, "the linked timer is the test host's");
  assert_eq!(delivered.load(Ordering::SeqCst), 1, "the delivery the decision handed back ran");
}

// The linked question answers with one number (#2379): every context the host
// names comes through, and `usize::MAX` names none, as the port says.
#[test]
fn the_linked_context_is_the_hosts_and_usize_max_names_none() {
  let linked = CONTEXTS.map(|_| execution_context_id());

  assert_eq!(linked, [Some(0), Some(7), None, None, Some(usize::MAX - 1)]);
}
