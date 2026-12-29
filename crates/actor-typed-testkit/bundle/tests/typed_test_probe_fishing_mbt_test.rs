// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of
//! `crates/actor-typed-testkit/bundle/specs/interface/typed_test_probe_fishing_contract.qnt` on a
//! real `TestProbe` (#2297). An `enter` step runs `within` and replays the
//! next steps inside its block, up to the `leave` or `failInside` that ends
//! it; `failInside` panics in the block. A `send` step tells the probe a
//! message whose kind is the outcome the fisher gives it. The fixtures come
//! from `scripts/quint_fixtures/typed_test_probe_fishing.py`.

use std::{
  any::Any,
  panic::{self, AssertUnwindSafe},
  time::Duration,
};

use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome, TestKitSettings};
use serde::Deserialize;

const INSIDE_PANIC: &str = "the replayed block panics";
const FISH_TIMEOUT: Duration = Duration::from_millis(500);
const SLACK: Duration = Duration::from_secs(5);
const OUTSIDE: Duration = Duration::from_secs(1_000_000);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct BigInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl BigInt {
  fn number(&self) -> u64 {
    self.value.parse().expect("a Quint bigint")
  }
}

#[derive(Clone, Debug, Deserialize)]
struct Block {
  end: BigInt,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  last_result: Vec<u64>,
  last_verdict: String,
  blocks: Vec<Block>,
  last_within: String,
}

/// What a step leaves that the probe shows: the last fish's result and
/// verdict, the end of the innermost block in seconds, and how the last
/// block ended.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  last_result: Vec<u64>,
  last_verdict: String,
  end: Option<u64>,
  last_within: String,
}

impl Row {
  fn observed(&self) -> Observed {
    Observed {
      last_result: self.last_result.clone(),
      last_verdict: self.last_verdict.clone(),
      end: self.blocks.last().map(|block| block.end.number()),
      last_within: self.last_within.clone(),
    }
  }
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  probe: Observed,
}

/// How a replay of rows inside a block stopped.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Exit {
  End,
  Leave,
  Fail,
}

/// The arguments of an action, `enter(0, 40)` giving `["0", "40"]`.
fn arguments(action: &str) -> Vec<String> {
  let inner = &action[action.find('(').expect("an argument list") + 1..action.len() - 1];
  inner.split(',').map(|argument| argument.trim().to_owned()).collect()
}

fn kind_of(name: &str) -> u64 {
  match name {
    | "Continue" => 1,
    | "Ignore" => 2,
    | "Complete" => 3,
    | "Fail" => 4,
    | "Echo" => 5,
    | other => panic!("unknown message kind {other}"),
  }
}

/// The real step a mutant's action stands for: the broken model claims the
/// probe answers that step the way the mutant does.
fn driven(action: &str) -> &str {
  match action {
    | "bugIgnoreCollects" | "bugTimeoutForgetsSeen" => "fish",
    | "bugPanicKeepsEnd" => "failInside",
    | "bugNoClamp(40)" => "enter(0, 40)",
    | real => real,
  }
}

/// The text of a panic, which the probe raises with `panic!` or `assert!`.
fn panic_text(failure: &(dyn Any + Send)) -> String {
  failure
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| failure.downcast_ref::<&str>().map(|text| (*text).to_owned()))
    .unwrap_or_default()
}

/// The messages between `seen messages [` and `]` of a fishing timeout.
fn seen_messages(text: &str) -> Vec<u64> {
  let start = text.find("seen messages [").expect("a timeout names the seen messages") + "seen messages [".len();
  let end = start + text[start..].find(']').expect("the seen messages end");
  text[start..end]
    .split(',')
    .filter(|item| !item.trim().is_empty())
    .map(|item| item.trim().parse().expect("a message"))
    .collect()
}

struct Replay<'a> {
  probe: &'a TestProbe<u64>,
  settings: TestKitSettings,
  next_seq: u64,
  last_result: Vec<u64>,
  last_verdict: String,
  last_within: String,
}

impl<'a> Replay<'a> {
  fn new(probe: &'a TestProbe<u64>, settings: TestKitSettings) -> Self {
    Self {
      probe,
      settings,
      next_seq: 0,
      last_result: Vec::new(),
      last_verdict: String::from("none"),
      last_within: String::from("none"),
    }
  }

  // The end of the innermost block in the model's seconds, which the time
  // factor dilates, rounded to its ten seconds; outside of a block
  // `remaining_or` answers its argument.
  fn end(&self) -> Option<u64> {
    let left = self.probe.remaining_or(OUTSIDE);
    (left != OUTSIDE).then(|| (left.div_f64(self.settings.time_factor()) + SLACK).as_secs() / 10 * 10)
  }

  fn observe(&self) -> Observed {
    Observed {
      last_result: self.last_result.clone(),
      last_verdict: self.last_verdict.clone(),
      end: self.end(),
      last_within: self.last_within.clone(),
    }
  }

  fn check(&self, row: &Row) -> Result<(), Box<Diverged>> {
    let probe = self.observe();
    let model = row.observed();
    if probe == model {
      Ok(())
    } else {
      Err(Box::new(Diverged { step: row.action.clone(), model, probe }))
    }
  }

  fn send(&mut self, kind: u64) {
    self.probe.actor_ref().tell(kind * 100 + self.next_seq);
    self.next_seq += 1;
  }

  fn fish(&mut self) {
    let probe = self.probe;
    let mut echoes = 0;
    let next_seq = self.next_seq;
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      probe.fish_for_message(FISH_TIMEOUT, "mbt", |message| match message / 100 {
        | 1 => FishingOutcome::Continue,
        | 2 => FishingOutcome::ContinueAndIgnore,
        | 3 => FishingOutcome::Complete,
        | 4 => FishingOutcome::Fail(String::from("failed")),
        | 5 => {
          probe.actor_ref().tell(300 + next_seq + echoes);
          echoes += 1;
          FishingOutcome::ContinueAndIgnore
        },
        | other => panic!("unknown message kind {other}"),
      })
    }));
    self.next_seq += echoes;
    match outcome {
      | Ok(collected) => {
        self.last_result = collected;
        self.last_verdict = String::from("complete");
      },
      | Err(failure) => {
        let text = panic_text(failure.as_ref());
        if text.starts_with("timeout") {
          self.last_result = seen_messages(&text);
          self.last_verdict = String::from("timeout");
        } else if text.starts_with("failed, hint: mbt") {
          self.last_result = Vec::new();
          self.last_verdict = String::from("fail");
        } else {
          panic::resume_unwind(failure);
        }
      },
    }
  }

  // Replays rows from `next` until the run ends or a `leave` or
  // `failInside` ends the block this call runs in; returns the index after
  // the last row it took and how it stopped.
  fn replay(&mut self, rows: &[Row], mut next: usize) -> Result<(usize, Exit), Box<Diverged>> {
    while let Some(row) = rows.get(next) {
      next += 1;
      match driven(&row.action) {
        | "init" => {},
        | "fish" | "fishEcho" => self.fish(),
        | "leave" => return Ok((next, Exit::Leave)),
        | "failInside" => return Ok((next, Exit::Fail)),
        | send if send.starts_with("send(") => self.send(kind_of(&arguments(send)[0])),
        | enter if enter.starts_with("enter(") => {
          let (after, exit) = self.enter(rows, row, enter, next)?;
          if exit == Exit::End {
            return Ok((after, Exit::End));
          }
          next = after;
          continue;
        },
        | other => panic!("unmapped Quint action {other}"),
      }
      self.check(row)?;
    }
    Ok((next, Exit::End))
  }

  // Runs `within` for the `enter` row and replays the following rows inside
  // its block. It checks the `enter` row inside the block, or after
  // `within` when the block never starts, and the row that ends the block
  // once `within` has returned or panicked.
  fn enter(&mut self, rows: &[Row], row: &Row, enter: &str, next: usize) -> Result<(usize, Exit), Box<Diverged>> {
    let arguments = arguments(enter);
    let seconds = |text: &str| Duration::from_secs(text.parse().expect("seconds"));
    // `within` dilates `max` and, as Pekko's does, not `min`; the model's
    // seconds are dilated ones, so `min` is dilated here.
    let (min, max) = (self.settings.dilated(seconds(&arguments[0])), seconds(&arguments[1]));
    let probe = self.probe;
    let mut inside: Option<Result<(usize, Exit), Box<Diverged>>> = None;
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      probe.within(min, max, || {
        self.last_within = String::from("none");
        let result = self.check(row).and_then(|()| self.replay(rows, next));
        let fail = matches!(result, Ok((_, Exit::Fail)));
        inside = Some(result);
        assert!(!fail, "{INSIDE_PANIC}");
      });
    }));
    let verdict = match outcome {
      | Ok(()) => "ok",
      | Err(failure) => match panic_text(failure.as_ref()) {
        | text if text.starts_with("required min time") => "minImpossible",
        | text if text.starts_with("block took") => "tooShort",
        | text if text == INSIDE_PANIC => "panicked",
        | _ => panic::resume_unwind(failure),
      },
    };
    self.last_within = verdict.to_owned();
    let Some(result) = inside else {
      self.check(row)?;
      return Ok((next, Exit::Leave));
    };
    let (after, exit) = result?;
    if exit != Exit::End {
      self.check(&rows[after - 1])?;
    }
    Ok((after, if exit == Exit::End { Exit::End } else { Exit::Leave }))
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut kit = ActorTestKit::new("TypedTestProbeFishingMbt");
  let result = {
    let settings = TestKitSettings::new();
    let probe = TestProbe::<u64>::with_settings(kit.system(), "fishing", settings);
    let mut replay = Replay::new(&probe, settings);
    replay.replay(rows, 0).map(|(end, _)| assert_eq!(end, rows.len(), "every row is replayed"))
  };
  kit.shutdown_test_kit();
  result
}

#[test]
fn typed_test_probe_fishing_replays_the_selected_runs() {
  let runs = runs(include_str!("typed_test_probe_fishing_traces.json"));
  assert_eq!(runs.len(), 8, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real probe at `step`, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model, probe }) if at == step && parted(&model, &probe) => {},
      | Ok(()) => panic!("{run}: the probe follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// The broken fisher collects an ignored message. The real one drops it.
#[test]
fn typed_test_probe_fishing_rejects_collecting_an_ignored_message() {
  rejects(
    include_str!("typed_test_probe_fishing_ignore_collects_traces.json"),
    "bugIgnoreCollectsTest",
    "bugIgnoreCollects",
    |model, probe| model.last_result == [100, 201, 302] && probe.last_result == [100, 302],
  );
}

// The broken fish reports no seen message at its timeout. The real one
// names the message it collected.
#[test]
fn typed_test_probe_fishing_rejects_forgetting_the_seen_messages() {
  rejects(
    include_str!("typed_test_probe_fishing_timeout_forgets_seen_traces.json"),
    "bugTimeoutForgetsSeenTest",
    "bugTimeoutForgetsSeen",
    |model, probe| model.last_result.is_empty() && probe.last_result == [100],
  );
}

// The broken block leaves its end in place when its body panics. The real
// one restores the end of the block around it.
#[test]
fn typed_test_probe_fishing_rejects_keeping_the_end_after_a_panic() {
  rejects(
    include_str!("typed_test_probe_fishing_panic_keeps_end_traces.json"),
    "bugPanicKeepsEndTest",
    "bugPanicKeepsEnd",
    |model, probe| model.end == Some(10) && probe.end == Some(40),
  );
}

// The broken inner block keeps its own max past the outer end. The real one
// ends with the block around it.
#[test]
fn typed_test_probe_fishing_rejects_an_unclamped_inner_block() {
  rejects(
    include_str!("typed_test_probe_fishing_no_clamp_traces.json"),
    "bugNoClampTest",
    "bugNoClamp(40)",
    |model, probe| model.end == Some(40) && probe.end == Some(20),
  );
}
