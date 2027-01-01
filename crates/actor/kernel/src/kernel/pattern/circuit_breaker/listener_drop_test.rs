// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Listeners that panic as a circuit breaker lets go of them (#4089).
//!
//! Not a port of a Pekko case: Pekko leaves the listeners to the garbage collector, which fails nobody.

use fraktor_actor_domain::pattern::CircuitBreakerPhase;

use super::{CallListener, CircuitBreakerListeners, TransitionListener};
use crate::kernel::{
  sync::Arc,
  tests::{in_a_child_process, Bombs},
};

fn transition(bombs: &Bombs) -> TransitionListener {
  let held = bombs.bomb();
  Arc::new(move || {
    held.touch();
    Ok(())
  })
}

fn call(bombs: &Bombs) -> CallListener {
  let held = bombs.bomb();
  Arc::new(move |_| {
    held.touch();
    Ok(())
  })
}

/// Two listeners for each of the seven events.
fn listeners(bombs: &Bombs) -> CircuitBreakerListeners {
  let mut listeners = CircuitBreakerListeners::default();
  for _ in 0..2 {
    for phase in [CircuitBreakerPhase::Closed, CircuitBreakerPhase::Open, CircuitBreakerPhase::HalfOpen] {
      listeners.add_transition(phase, transition(bombs));
    }
    listeners.add_breaker_open(transition(bombs));
    listeners.add_call_success(call(bombs));
    listeners.add_call_failure(call(bombs));
    listeners.add_call_timeout(call(bombs));
  }
  listeners
}

#[test]
fn the_listeners_of_a_breaker() {
  in_a_child_process(module_path!(), "the_listeners_of_a_breaker", |bombs| {
    bombs.go_with(14, || listeners(bombs));
  });
}

#[test]
fn the_listeners_of_one_event_that_outlive_the_breaker() {
  in_a_child_process(module_path!(), "the_listeners_of_one_event_that_outlive_the_breaker", |bombs| {
    bombs.go_with(2, || listeners(bombs).transition(CircuitBreakerPhase::Closed));
    bombs.go_with(2, || listeners(bombs).transition(CircuitBreakerPhase::Open));
    bombs.go_with(2, || listeners(bombs).transition(CircuitBreakerPhase::HalfOpen));
    bombs.go_with(2, || listeners(bombs).breaker_open());
    bombs.go_with(2, || listeners(bombs).call_success());
    bombs.go_with(2, || listeners(bombs).call_failure());
    bombs.go_with(2, || listeners(bombs).call_timeout());
  });
}
