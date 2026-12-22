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

//! Replay the empty-read race in `tokio_channel_wait.qnt`. The read and
//! post are observable immediately. Arming is observable only at the next
//! boundary, when the real wait either finishes before its deadline or misses it.

use std::{
  collections::BTreeMap,
  time::{Duration, Instant},
};

use fraktor_actor_port::Transport;
use serde::Deserialize;

use super::TokioChannel;
use crate::{
  tests::dilated,
  wait::{deadline_after, poll_within},
};

const RUN: &str = "pollWithinReceivesPostBetweenArmAndParkTest";

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  s: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  waiter: Waiter,
  pending: bool,
  last_polled: u32,
}

#[derive(Deserialize)]
struct Waiter {
  tag: String,
}

impl TraceRow {
  fn check(&self, step: usize, waiter: &str, pending: bool, item: Option<u32>) -> Result<(), String> {
    let at = format!("step {step} ({})", self.action);
    if self.s.waiter.tag != waiter {
      return Err(format!("{at} waiter: expected {}, got {waiter}", self.s.waiter.tag));
    }
    if self.s.pending != pending {
      return Err(format!("{at} pending: expected {}, got {pending}", self.s.pending));
    }
    let last = item.unwrap_or(0);
    if self.s.last_polled != last {
      return Err(format!("{at} lastPolled: expected {}, got {last}", self.s.last_polled));
    }
    Ok(())
  }
}

fn race_post(channel: &TokioChannel<u32>, item: Option<u32>, rows: &[TraceRow]) -> Result<bool, String> {
  let waiter = if item.is_none() { "ChReadEmpty" } else { "ChIdle" };
  for (index, row) in rows.iter().enumerate() {
    match (index, row.action.as_str()) {
      | (0, "beginPollWithin") => {},
      | (1, "post") => channel.post(1),
      | _ => return Err(format!("unexpected action {} after the first read", row.action)),
    }
    row.check(index + 1, waiter, channel.has_pending(), item)?;
  }
  Ok(channel.has_pending())
}

fn replay(json: &str) -> Result<(), String> {
  let traces: BTreeMap<String, [TraceRow; 4]> = serde_json::from_str(json).expect("channel wait fixture decodes");
  let [init, race @ .., park] = &traces[RUN];
  assert_eq!(init.action, "init");
  assert_eq!(park.action, "parkPollWithin");

  let channel = TokioChannel::new();
  init.check(0, "ChIdle", channel.has_pending(), None)?;
  let deadline = deadline_after(dilated(Duration::from_secs(2))).expect("finite wait");
  let mut posted = None;
  let item = poll_within(&channel.arrived, Some(deadline), || {
    let item = channel.take();
    if posted.is_none() {
      posted = Some(race_post(&channel, item, race));
    }
    item
  });
  let before_deadline = Instant::now() < deadline;
  let pending_after_post = posted.expect("poll_within must read the queue")?;
  // The trace ends before the timeout recheck can take the queued item.
  let result = if before_deadline {
    park.check(3, "ChIdle", channel.has_pending(), item)
  } else {
    park.check(3, "ChParked", pending_after_post, None)
  };
  result.map_err(|detail| format!("{detail}, beforeDeadline={before_deadline}, returned={item:?}"))
}

#[test]
fn tokio_channel_wait_replays_positive_runs() {
  replay(include_str!("../tests/tokio_channel_wait_traces.json"))
    .unwrap_or_else(|err| panic!("{RUN} diverged at {err}"));
}

#[test]
fn tokio_channel_wait_rejects_lost_post() {
  let trace = include_str!("../tests/tokio_channel_wait_lose_post_during_poll_within_traces.json");
  let mismatch = replay(trace).expect_err("LosePostDuringPollWithin must diverge");
  assert_eq!(
    mismatch,
    "step 3 (parkPollWithin) waiter: expected ChParked, got ChIdle, beforeDeadline=true, returned=Some(1)"
  );
}

#[test]
fn the_final_read_takes_a_post_at_the_deadline() {
  let channel = TokioChannel::new();
  let mut reads = 0;
  let item = poll_within(&channel.arrived, Some(Instant::now()), || {
    let item = channel.take();
    reads += 1;
    if reads == 1 {
      assert_eq!(item, None);
      channel.post(1);
    }
    item
  });
  assert_eq!(item, Some(1));
  assert_eq!(reads, 2);
  assert!(!channel.has_pending());
}
