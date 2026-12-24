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

use spin::Mutex;

use super::DefaultResizer;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::routing::{Resizer, Routee};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::supervision::ActorError;
use alloc::vec::Vec;
struct NoOpActor;

impl Actor for NoOpActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Records, while it processes a message, the pressure a resizer with
/// threshold 0 reads from it.
struct SelfPressure {
  seen: Arc<Mutex<Option<i32>>>,
}

impl Actor for SelfPressure {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let resizer = with_threshold(0);
    *self.seen.lock() = Some(resizer.pressure(&[Routee::ActorRef(context.self_ref())]));
    Ok(())
  }
}

fn with_threshold(pressure_threshold: i32) -> DefaultResizer {
  DefaultResizer::new(1, 10, pressure_threshold, 0.2, 0.3, 0.1, 10).expect("the values are valid")
}

// The original's bounds are `Int`s (`DefaultResizer(lowerBound: Int, upperBound: Int, ...)`).
#[test]
fn bounds_that_an_int_cannot_hold_are_refused() {
  let above = u32::try_from(i32::MAX).unwrap() + 1;
  assert!(DefaultResizer::new(above, above, 1, 0.2, 0.3, 0.1, 10).is_err());
  assert!(DefaultResizer::new(1, above, 1, 0.2, 0.3, 0.1, 10).is_err());
  let max = u32::try_from(i32::MAX).unwrap();
  assert_eq!(DefaultResizer::new(max, max, 1, 0.2, 0.3, 0.1, 10).expect("an Int bound").clamp(0), i32::MAX);
}

#[test]
fn is_time_for_resize_every_messages_per_resize_from_the_initial_resize() {
  let resizer = DefaultResizer::new(1, 10, 1, 0.2, 0.3, 0.1, 3).unwrap();
  let times: Vec<u64> = (0..10).filter(|counter| resizer.is_time_for_resize(*counter).unwrap()).collect();
  assert_eq!(times, [0, 3, 6, 9]);
}

#[test]
fn clamp_keeps_the_proposed_size_between_the_bounds() {
  let resizer = DefaultResizer::new(2, 5, 1, 0.2, 0.3, 0.1, 10).unwrap();
  assert_eq!(resizer.clamp(-3), 2);
  assert_eq!(resizer.clamp(1), 2);
  assert_eq!(resizer.clamp(4), 4);
  assert_eq!(resizer.clamp(12), 5);
}

struct DefaultClamp;

impl Resizer for DefaultClamp {
  fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

#[test]
fn the_default_clamp_keeps_at_least_one_routee() {
  assert_eq!(DefaultClamp.clamp(-4), 1);
  assert_eq!(DefaultClamp.clamp(0), 1);
  assert_eq!(DefaultClamp.clamp(7), 7);
}

#[test]
fn rampup_and_backoff_round_as_the_original() {
  let resizer = DefaultResizer::new(1, 10, 1, 0.25, 0.5, 0.25, 10).unwrap();
  // math.ceil(0.25 * 3) = 1, math.ceil(0.25 * 8) = 2
  assert_eq!(resizer.rampup(3, 3), 1);
  assert_eq!(resizer.rampup(8, 8), 2);
  // math.floor(-0.25 * 3) = -1, math.floor(-0.25 * 8) = -2
  assert_eq!(resizer.backoff(0, 3), -1);
  assert_eq!(resizer.backoff(0, 8), -2);
  // A capacity of 0 never backs off.
  assert_eq!(resizer.backoff(0, 0), 0);
  // filter adds the two
  assert_eq!(resizer.filter(8, 8), 2);
  assert_eq!(resizer.filter(0, 8), -2);
}

#[test]
fn a_rampup_rate_that_overflows_saturates_as_the_jvm_converts() {
  let resizer = DefaultResizer::new(1, 10, 1, f64::INFINITY, 0.3, 0.1, 10).unwrap();
  assert_eq!(resizer.rampup(4, 4), i32::MAX);
  let nan = DefaultResizer::new(1, 10, 1, f64::NAN, 0.3, 0.1, 10).unwrap();
  assert_eq!(nan.rampup(4, 4), 0);
}

#[test]
fn capacity_keeps_the_pool_between_the_bounds() {
  // Every routee busy: rampup proposes ceil(1.0 * 3) = 3 more, and the upper
  // bound 4 cuts the change to 1.
  let resizer = DefaultResizer::new(2, 4, 1, 1.0, 0.3, 0.1, 10).unwrap();
  let mut system = ActorSystem::new("DefaultResizerCapacity", Arc::new(ChannelBoundary::new()));
  let routees: Vec<Routee> = (0..3).map(|_| Routee::ActorRef(system.actor_of(Props::new(|| NoOpActor)))).collect();
  system.run_until_idle();
  for routee in &routees {
    if let Routee::ActorRef(actor_ref) = routee {
      actor_ref.tell(1_u32, system.dead_letters());
    }
  }
  assert_eq!(resizer.pressure(&routees), 3);
  assert_eq!(resizer.capacity(&routees), 1);
  system.run_until_idle();
  // Idle: backoff proposes floor(-0.1 * 3) = -1, and the lower bound 2 keeps it.
  assert_eq!(resizer.pressure(&routees), 0);
  assert_eq!(resizer.capacity(&routees), -1);
}

#[test]
fn pressure_of_one_counts_scheduled_routees_with_messages() {
  let resizer = with_threshold(1);
  let mut system = ActorSystem::new("DefaultResizerPressureOne", Arc::new(ChannelBoundary::new()));
  let busy = system.actor_of(Props::new(|| NoOpActor));
  let idle = system.actor_of(Props::new(|| NoOpActor));
  system.run_until_idle();
  busy.tell(1_u32, system.dead_letters());
  let routees = [Routee::ActorRef(busy), Routee::ActorRef(idle), Routee::NoRoutee];
  assert_eq!(resizer.pressure(&routees), 1);
  system.run_until_idle();
  assert_eq!(resizer.pressure(&routees), 0);
}

#[test]
fn pressure_above_one_counts_routees_with_at_least_the_threshold_of_messages() {
  let resizer = with_threshold(3);
  let mut system = ActorSystem::new("DefaultResizerPressureThree", Arc::new(ChannelBoundary::new()));
  let three = system.actor_of(Props::new(|| NoOpActor));
  let two = system.actor_of(Props::new(|| NoOpActor));
  system.run_until_idle();
  for _ in 0..3 {
    three.tell(1_u32, system.dead_letters());
  }
  for _ in 0..2 {
    two.tell(1_u32, system.dead_letters());
  }
  assert_eq!(resizer.pressure(&[Routee::ActorRef(three), Routee::ActorRef(two)]), 1);
  system.run_until_idle();
}

#[test]
fn pressure_below_one_counts_routees_processing_a_message() {
  let mut system = ActorSystem::new("DefaultResizerPressureZero", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(Mutex::new(None));
  let actor = system.actor_of(Props::new({
    let seen = Arc::clone(&seen);
    move || SelfPressure { seen: Arc::clone(&seen) }
  }));
  system.run_until_idle();
  // Queued but not processing: not busy.
  actor.tell(1_u32, system.dead_letters());
  assert_eq!(with_threshold(0).pressure(&[Routee::ActorRef(actor)]), 0);
  system.run_until_idle();
  assert_eq!(*seen.lock(), Some(1));
}

#[test]
fn pressure_of_an_unstarted_routee_follows_the_other_cell_branch() {
  let mut system = ActorSystem::new("DefaultResizerUnstarted", Arc::new(ChannelBoundary::new()));
  let unstarted = system.actor_of(Props::new(|| NoOpActor));
  assert!(!unstarted.mailbox_endpoint().expect("mailbox endpoint").is_started());
  let routees = [Routee::ActorRef(unstarted.clone())];
  // Below 1, an unstarted cell is always busy.
  assert_eq!(with_threshold(0).pressure(&routees), 1);
  // For 1, it is busy once it holds a message, scheduled or not.
  assert_eq!(with_threshold(1).pressure(&routees), 0);
  unstarted.tell(1_u32, system.dead_letters());
  assert_eq!(with_threshold(1).pressure(&routees), 1);
  system.run_until_idle();
}
