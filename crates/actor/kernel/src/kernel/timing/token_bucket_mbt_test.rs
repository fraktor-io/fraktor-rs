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

//! Model-based tests that replay `specs/token_bucket.qnt` traces against
//! [`TokenBucket`](super::super::TokenBucket) via `quint-connect`.

use alloc::format;
use core::{
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::TokenBucket;
use crate::kernel::tests::{assert_rejects_mutants, pick_i64, run_mbt, TraceMutant};
use fraktor_actor_port::Clock;

use alloc::sync::Arc;
use std::io;
const CAPACITY: i64 = 5;
const PERIOD: i64 = 3;

#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new(time: i64) -> Self {
    Self(Arc::new(AtomicU64::new(time as u64)))
  }

  fn set(&self, time: i64) {
    self.0.store(time as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TokenBucketState {
  available: i64,
  #[serde(rename = "lastUpdate")]
  last_update: i64,
  now: i64,
  t0: i64,
  started: bool,
  #[serde(rename = "lastDelay")]
  last_delay: i64,
}

struct TokenBucketDriver {
  clock: ManualClock,
  bucket: TokenBucket<ManualClock>,
  now: i64,
  t0: i64,
  started: bool,
  last_delay: i64,
}

impl Default for TokenBucketDriver {
  fn default() -> Self {
    let clock = ManualClock::new(0);
    let bucket = TokenBucket::new(CAPACITY, PERIOD, clock.clone()).unwrap();
    Self { clock, bucket, now: 0, t0: 0, started: false, last_delay: 0 }
  }
}

impl State<TokenBucketDriver> for TokenBucketState {
  fn from_driver(driver: &TokenBucketDriver) -> Result<Self> {
    Ok(Self {
      available: driver.bucket.available_tokens,
      last_update: driver.bucket.last_update,
      now: driver.now,
      t0: driver.t0,
      started: driver.started,
      last_delay: driver.last_delay,
    })
  }
}

impl ReplayDriver for TokenBucketDriver {
  type State = TokenBucketState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        let t = pick_i64(step, "t")?;
        self.clock.set(t);
        self.bucket = TokenBucket::new(CAPACITY, PERIOD, self.clock.clone()).unwrap();
        self.bucket.init();
        self.now = t;
        self.t0 = t;
        self.started = true;
        self.last_delay = 0;
      },
      | "advanceStep" => {
        let d = pick_i64(step, "d")?;
        self.now = self.now.wrapping_add(d);
        self.clock.set(self.now);
      },
      | "offerStep" => {
        let cost = pick_i64(step, "cost")?;
        self.last_delay = self.bucket.offer(cost).unwrap();
      },
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TokenBucketDriver {
  type State = TokenBucketState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn token_bucket_matches_quint_spec() {
  run_mbt(
    stringify!(token_bucket_matches_quint_spec),
    "../../crates/actor/kernel/specs/interface/token_bucket_contract.qnt",
    None,
    "0x12345",
    50,
    20,
    TokenBucketDriver::default(),
  );
}

type Mutant = TraceMutant<'static, TokenBucketState>;

// Negative controls (#739): the offers of the model take one of the bugs the
// spec names, and the real bucket rejects their traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn token_bucket_rejects_each_mutant() {
  assert_rejects_mutants(
    stringify!(token_bucket_matches_quint_spec),
    "../../crates/actor/kernel/specs/interface/token_bucket_contract.qnt",
    None,
    ("0x12345", 50, 20),
    &[
      // The tokens that arrive are not capped at the capacity.
      Mutant {
        name: "no-cap",
        from: "offerWith(\"none\", cost)",
        to: "offerWith(\"nocap\", cost)",
        // The uncapped tokens are what the offer takes from, and they decide
        // its delay.
        differs: |model, rust| (model.available, model.last_delay) != (rust.available, rust.last_delay),
      },
      // The delay ignores the time already spent towards the next token.
      Mutant {
        name: "naive-delay",
        from: "offerWith(\"none\", cost)",
        to: "offerWith(\"naive\", cost)",
        differs: |model, rust| model.last_delay != rust.last_delay,
      },
      // The delay waits one period too long.
      Mutant {
        name: "extra-period",
        from: "offerWith(\"none\", cost)",
        to: "offerWith(\"extra\", cost)",
        differs: |model, rust| model.last_delay != rust.last_delay,
      },
    ],
    TokenBucketDriver::default,
  );
}
