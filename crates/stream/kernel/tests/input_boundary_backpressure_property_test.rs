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

//! Generated checks for input prefetch and output demand.

// Property-based tests of the actor-boundary backpressure budgets (#2306).
// Mirrors Pekko's `BatchingActorInputBoundary` and `ActorOutputBoundary`
// (v2.0.0 `stream/impl/fusing/ActorGraphInterpreter.scala:159-300, 441-591`):
// the input side prefetches its buffer size, re-requests half of it after
// every half drained, and never lets requested-but-undelivered elements
// exceed the buffer; the output side adds demand saturating at `Long.MaxValue`
// and spends one unit per element. A fixed-seed SplitMix64 drives event
// sequences; every step is checked against a counting model. Each property
// also runs against budgets broken on purpose, and each broken budget must
// fail exactly the properties named for it. These are not ports of Pekko
// cases and are not counted in the ledger.

use std::collections::BTreeSet;

use fraktor_stream_kernel_domain::boundary::{BoundaryDemand, BoundaryDemandError, InputBufferBudget};

const SEED: u64 = 0x2306_BAC4_9E55_0001;
const CASES: usize = 400;
const STEPS: usize = 64;

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: u64) -> u64 {
    self.next_u64() % bound
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Property {
  NeverMoreOutstandingThanCapacity,
  KeepsCreditWhileOpen,
  RequestedEqualsReceivedPlusInFlight,
  ReplenishesLikePekko,
  // fraktor's contract, not Pekko's: an element nobody requested is refused
  // (Pekko accepts it while the buffer has room; findings S1).
  FraktorRefusesUnsolicitedElements,
  NoRequestAfterCompletion,
  CancelDiscardsTheBuffer,
  // fraktor's contract, not Pekko's: cancelling after upstream completion still
  // empties the buffer (Pekko clears it only before completion; findings S3).
  FraktorCancelAfterCompletionDiscardsTheBuffer,
  DemandCountsLikePekko,
  NonPositiveRequestIsRejected,
}

#[derive(Clone, Copy, Debug)]
enum Event {
  Next,
  Unsolicited,
  Dequeue,
  Complete,
  Cancel,
}

trait Budget: Copy {
  fn new(capacity: u32) -> Self;
  fn on_subscribe(self) -> (Self, u32);
  fn on_next(self) -> Option<Self>;
  fn on_dequeue(self) -> Option<(Self, u32)>;
  fn on_complete(self) -> Self;
  fn on_cancel(self) -> Self;
  fn real(self) -> InputBufferBudget;
}

impl Budget for InputBufferBudget {
  fn new(capacity: u32) -> Self {
    InputBufferBudget::new(capacity)
  }

  fn on_subscribe(self) -> (Self, u32) {
    InputBufferBudget::on_subscribe(self)
  }

  fn on_next(self) -> Option<Self> {
    InputBufferBudget::on_next(self)
  }

  fn on_dequeue(self) -> Option<(Self, u32)> {
    InputBufferBudget::on_dequeue(self)
  }

  fn on_complete(self) -> Self {
    InputBufferBudget::on_complete(self)
  }

  fn on_cancel(self) -> Self {
    InputBufferBudget::on_cancel(self)
  }

  fn real(self) -> InputBufferBudget {
    self
  }
}

/// Pekko's counters: `inputBufferElements`, `batchRemaining` (an `Int` that
/// keeps falling after completion), `upstreamCompleted`, and what was asked of
/// upstream versus what arrived.
struct PekkoInput {
  capacity: u32,
  buffered: u32,
  batch_remaining: i64,
  completed: bool,
  requested: u64,
  received: u64,
}

impl PekkoInput {
  fn batch(&self) -> u32 {
    (self.capacity / 2).max(1)
  }

  fn next(&mut self) -> bool {
    let accepts = !self.completed && self.received < self.requested && self.buffered < self.capacity;
    if accepts {
      self.buffered += 1;
      self.received += 1;
    }
    accepts
  }

  fn dequeue(&mut self) -> Option<u32> {
    if self.buffered == 0 {
      return None;
    }
    self.buffered -= 1;
    self.batch_remaining -= 1;
    if self.batch_remaining == 0 && !self.completed {
      self.batch_remaining = i64::from(self.batch());
      self.requested += u64::from(self.batch());
      return Some(self.batch());
    }
    Some(0)
  }
}

fn draw_events(rng: &mut SplitMix64) -> Vec<Event> {
  (0..STEPS)
    .map(|_| match rng.below(100) {
      | 0..=44 => Event::Next,
      | 45..=49 => Event::Unsolicited,
      | 50..=96 => Event::Dequeue,
      | 97..=98 => Event::Complete,
      | _ => Event::Cancel,
    })
    .collect()
}

struct Run<B: Budget> {
  budget: B,
  model: PekkoInput,
  accepted: u64,
  dequeued: u64,
  discarded: u64,
  ended: bool,
  upstream_completed: bool,
}

impl<B: Budget> Run<B> {
  fn start(capacity: u32) -> (Self, BTreeSet<Property>) {
    let (budget, prefetch) = B::new(capacity).on_subscribe();
    let model = PekkoInput {
      capacity,
      buffered: 0,
      batch_remaining: i64::from((capacity / 2).max(1)),
      completed: false,
      requested: u64::from(capacity),
      received: 0,
    };
    let broken = if prefetch == capacity { BTreeSet::new() } else { BTreeSet::from([Property::ReplenishesLikePekko]) };
    (Self { budget, model, accepted: 0, dequeued: 0, discarded: 0, ended: false, upstream_completed: false }, broken)
  }

  fn apply(&mut self, event: Event, broken: &mut BTreeSet<Property>) {
    match event {
      | Event::Next | Event::Unsolicited => {
        let unsolicited = self.model.received == self.model.requested;
        if matches!(event, Event::Next) == unsolicited {
          return;
        }
        let pekko_would_accept = !self.model.completed && self.model.buffered < self.model.capacity;
        let expected = self.model.next();
        let accepted = self.budget.on_next();
        if accepted.is_some() != expected {
          broken.insert(if unsolicited && pekko_would_accept {
            Property::FraktorRefusesUnsolicitedElements
          } else {
            Property::ReplenishesLikePekko
          });
        }
        if let Some(next) = accepted {
          self.budget = next;
          self.accepted += 1;
        }
      },
      | Event::Dequeue => self.dequeue(broken),
      | Event::Complete => {
        self.upstream_completed = true;
        self.model.completed = true;
        self.ended = true;
        self.budget = self.budget.on_complete();
      },
      | Event::Cancel => {
        self.model.completed = true;
        self.ended = true;
        self.discarded += u64::from(self.model.buffered);
        self.model.buffered = 0;
        self.budget = self.budget.on_cancel();
        if self.budget.real().buffered != 0 {
          broken.insert(if self.upstream_completed {
            Property::FraktorCancelAfterCompletionDiscardsTheBuffer
          } else {
            Property::CancelDiscardsTheBuffer
          });
        }
      },
    }
  }

  fn dequeue(&mut self, broken: &mut BTreeSet<Property>) {
    let expected = self.model.dequeue();
    let actual = self.budget.on_dequeue();
    if actual.map(|(_, replenish)| replenish) != expected {
      broken.insert(Property::ReplenishesLikePekko);
    }
    if let Some((next, replenish)) = actual {
      self.budget = next;
      self.dequeued += 1;
      if self.ended && replenish > 0 {
        broken.insert(Property::NoRequestAfterCompletion);
      }
    }
  }

  fn check_invariants(&self, broken: &mut BTreeSet<Property>) {
    let real = self.budget.real();
    let outstanding = u64::from(real.buffered) + u64::from(real.in_flight);
    if outstanding > u64::from(real.capacity) {
      broken.insert(Property::NeverMoreOutstandingThanCapacity);
    }
    if !self.ended && outstanding + u64::from(real.batch_size) <= u64::from(real.capacity) {
      broken.insert(Property::KeepsCreditWhileOpen);
    }
    let requested_by_budget = self.accepted + u64::from(real.in_flight);
    let delivered = self.dequeued + u64::from(real.buffered) + self.discarded;
    if requested_by_budget != self.model.requested || delivered != self.accepted {
      broken.insert(Property::RequestedEqualsReceivedPlusInFlight);
    }
  }
}

fn input_violations<B: Budget>() -> BTreeSet<Property> {
  let mut rng = SplitMix64 { state: SEED };
  let mut broken = BTreeSet::new();
  for _ in 0..CASES {
    let capacity = 1u32 << rng.below(7);
    let (mut run, started) = Run::<B>::start(capacity);
    broken.extend(started);
    for event in draw_events(&mut rng) {
      run.apply(event, &mut broken);
      run.check_invariants(&mut broken);
    }
  }
  broken
}

macro_rules! broken_budget {
  ($name:ident, $($method:ident => $body:expr),+ $(,)?) => {
    #[derive(Clone, Copy)]
    struct $name(InputBufferBudget);

    impl Budget for $name {
      fn new(capacity: u32) -> Self { Self(InputBufferBudget::new(capacity)) }
      fn on_subscribe(self) -> (Self, u32) { let (b, n) = self.0.on_subscribe(); (Self(b), n) }
      fn on_complete(self) -> Self { Self(self.0.on_complete()) }
      fn real(self) -> InputBufferBudget { self.0 }
      $(broken_budget!(@method $method, $body);)+
    }
  };
  (@method on_next, $body:expr) => { fn on_next(self) -> Option<Self> { ($body)(self.0).map(Self) } };
  (@method on_dequeue, $body:expr) => {
    fn on_dequeue(self) -> Option<(Self, u32)> { ($body)(self.0).map(|(b, n)| (Self(b), n)) }
  };
  (@method on_cancel, $body:expr) => { fn on_cancel(self) -> Self { Self(($body)(self.0)) } };
}

fn dequeue_with(budget: InputBufferBudget, extra: u32, add_in_flight: bool) -> Option<(InputBufferBudget, u32)> {
  let (mut next, replenish) = budget.on_dequeue()?;
  if replenish == 0 {
    return Some((next, 0));
  }
  if !add_in_flight {
    next.in_flight -= replenish;
  }
  next.in_flight += extra;
  Some((next, replenish + extra))
}

broken_budget!(OverRequests,
  on_next => InputBufferBudget::on_next,
  on_dequeue => |b| dequeue_with(b, 1, true),
  on_cancel => InputBufferBudget::on_cancel,
);
broken_budget!(LosesTheReplenishCredit,
  on_next => InputBufferBudget::on_next,
  on_dequeue => |b| dequeue_with(b, 0, false),
  on_cancel => InputBufferBudget::on_cancel,
);
broken_budget!(RequestsAfterCompletion,
  on_next => InputBufferBudget::on_next,
  on_dequeue => |b: InputBufferBudget| {
    let reopened = InputBufferBudget { upstream_completed: false, ..b };
    reopened.on_dequeue().map(|(next, n)| (InputBufferBudget { upstream_completed: b.upstream_completed, ..next }, n))
  },
  on_cancel => InputBufferBudget::on_cancel,
);
broken_budget!(AcceptsUnsolicitedElements,
  on_next => |b: InputBufferBudget| {
    let solicited = InputBufferBudget { in_flight: b.in_flight.max(1), ..b };
    solicited.on_next().map(|next| InputBufferBudget { in_flight: b.in_flight.saturating_sub(1), ..next })
  },
  on_dequeue => InputBufferBudget::on_dequeue,
  on_cancel => InputBufferBudget::on_cancel,
);
broken_budget!(CancelKeepsTheBuffer,
  on_next => InputBufferBudget::on_next,
  on_dequeue => InputBufferBudget::on_dequeue,
  on_cancel => |b: InputBufferBudget| InputBufferBudget { upstream_completed: true, ..b },
);

trait Demand: Copy {
  fn add(self, elements: i64) -> Result<Self, BoundaryDemandError>;
  fn consume(self) -> Option<Self>;
  fn remaining(self) -> i64;
}

impl Demand for BoundaryDemand {
  fn add(self, elements: i64) -> Result<Self, BoundaryDemandError> {
    self.add_saturating(elements)
  }

  fn consume(self) -> Option<Self> {
    self.consume_one()
  }

  fn remaining(self) -> i64 {
    BoundaryDemand::remaining(self)
  }
}

fn demand_violations<D: Demand>(zero: D) -> BTreeSet<Property> {
  const REQUESTS: [i64; 8] = [i64::MAX, i64::MAX - 1, i64::MAX / 2 + 1, 1, 2, 7, 0, -3];
  let mut rng = SplitMix64 { state: SEED };
  let mut broken = BTreeSet::new();
  for _ in 0..CASES {
    let (mut demand, mut model) = (zero, 0i128);
    for _ in 0..STEPS {
      if rng.below(3) == 0 {
        let elements = REQUESTS[rng.below(REQUESTS.len() as u64) as usize];
        match (demand.add(elements), elements < 1) {
          | (Err(_), true) => {},
          | (Ok(next), false) => {
            model = (model + i128::from(elements)).min(i128::from(i64::MAX));
            demand = next;
          },
          | (Ok(next), true) => {
            broken.insert(Property::NonPositiveRequestIsRejected);
            demand = next;
          },
          | (Err(_), false) => {
            broken.insert(Property::DemandCountsLikePekko);
          },
        }
      } else {
        match demand.consume() {
          | Some(next) if model > 0 => {
            model -= 1;
            demand = next;
          },
          | None if model == 0 => {},
          | other => {
            broken.insert(Property::DemandCountsLikePekko);
            demand = other.unwrap_or(demand);
          },
        }
      }
      if i128::from(demand.remaining()) != model {
        broken.insert(Property::DemandCountsLikePekko);
        model = i128::from(demand.remaining());
      }
    }
  }
  broken
}

#[derive(Clone, Copy)]
struct WrappingDemand(i64);

impl Demand for WrappingDemand {
  fn add(self, elements: i64) -> Result<Self, BoundaryDemandError> {
    if elements < 1 {
      Err(BoundaryDemandError::NonPositiveRequest)
    } else {
      Ok(Self(self.0.wrapping_add(elements)))
    }
  }

  fn consume(self) -> Option<Self> {
    (self.0 > 0).then(|| Self(self.0 - 1))
  }

  fn remaining(self) -> i64 {
    self.0
  }
}

#[derive(Clone, Copy)]
struct LenientDemand(BoundaryDemand);

impl Demand for LenientDemand {
  fn add(self, elements: i64) -> Result<Self, BoundaryDemandError> {
    if elements < 1 {
      Ok(self)
    } else {
      self.0.add_saturating(elements).map(Self)
    }
  }

  fn consume(self) -> Option<Self> {
    Some(self.0.consume_one().map_or(self, Self))
  }

  fn remaining(self) -> i64 {
    self.0.remaining()
  }
}

// The drawn sequences never drain half of a 64-element buffer before ending,
// so this fixed case reaches the first replenish at that capacity.
#[test]
fn a_64_element_buffer_replenishes_32_after_32_dequeues() {
  let (mut budget, prefetch) = InputBufferBudget::new(64).on_subscribe();
  assert_eq!(prefetch, 64);
  for round in 1..=32 {
    budget = budget.on_next().expect("a requested element is accepted");
    let (next, replenish) = budget.on_dequeue().expect("the buffered element is dequeued");
    budget = next;
    assert_eq!(replenish, if round == 32 { 32 } else { 0 }, "dequeue {round}");
  }
}

#[test]
fn the_real_budgets_keep_every_property() {
  assert_eq!(input_violations::<InputBufferBudget>(), BTreeSet::new());
  assert_eq!(demand_violations(BoundaryDemand::zero()), BTreeSet::new());
}

#[test]
fn over_requesting_is_caught_as_a_buffer_overrun_risk() {
  let expected = BTreeSet::from([
    Property::NeverMoreOutstandingThanCapacity,
    Property::RequestedEqualsReceivedPlusInFlight,
    Property::ReplenishesLikePekko,
    Property::FraktorRefusesUnsolicitedElements,
  ]);
  assert_eq!(input_violations::<OverRequests>(), expected);
}

#[test]
fn losing_the_replenish_credit_is_caught_as_starvation() {
  let expected = BTreeSet::from([
    Property::KeepsCreditWhileOpen,
    Property::RequestedEqualsReceivedPlusInFlight,
    Property::ReplenishesLikePekko,
  ]);
  assert_eq!(input_violations::<LosesTheReplenishCredit>(), expected);
}

#[test]
fn requesting_after_completion_is_caught() {
  let expected = BTreeSet::from([
    Property::RequestedEqualsReceivedPlusInFlight,
    Property::ReplenishesLikePekko,
    Property::NoRequestAfterCompletion,
  ]);
  assert_eq!(input_violations::<RequestsAfterCompletion>(), expected);
}

#[test]
fn accepting_unsolicited_elements_is_caught() {
  let expected = BTreeSet::from([
    Property::NeverMoreOutstandingThanCapacity,
    Property::RequestedEqualsReceivedPlusInFlight,
    Property::ReplenishesLikePekko,
    Property::FraktorRefusesUnsolicitedElements,
  ]);
  assert_eq!(input_violations::<AcceptsUnsolicitedElements>(), expected);
}

#[test]
fn keeping_the_buffer_on_cancel_is_caught() {
  let expected = BTreeSet::from([
    Property::RequestedEqualsReceivedPlusInFlight,
    Property::ReplenishesLikePekko,
    Property::CancelDiscardsTheBuffer,
    Property::FraktorCancelAfterCompletionDiscardsTheBuffer,
  ]);
  assert_eq!(input_violations::<CancelKeepsTheBuffer>(), expected);
}

#[test]
fn wrapping_demand_is_caught() {
  assert_eq!(demand_violations(WrappingDemand(0)), BTreeSet::from([Property::DemandCountsLikePekko]));
}

#[test]
fn accepting_zero_requests_and_spending_absent_demand_is_caught() {
  let expected = BTreeSet::from([Property::DemandCountsLikePekko, Property::NonPositiveRequestIsRejected]);
  assert_eq!(demand_violations(LenientDemand(BoundaryDemand::zero())), expected);
}
