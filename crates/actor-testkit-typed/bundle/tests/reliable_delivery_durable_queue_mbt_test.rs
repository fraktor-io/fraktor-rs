// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the contract for the state of a durable producer queue on
//! [`State`](fraktor_actor_typed_kernel::delivery::durable_producer_queue::State) (#434).

use std::collections::{BTreeMap, BTreeSet};

use fraktor_actor_typed_kernel::delivery::{
  durable_producer_queue::{ConfirmationQualifier, MessageSent, State, NO_QUALIFIER},
  MessageOrChunk,
};
use fraktor_testkit_itf::replay::{ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::Deserialize;

use super::{
  reliable_delivery_durable_path::chunk,
  reliable_delivery_walk::{
    divergences, mutant_copy, pick, replay_cached, replay_cached_mutant, Divergence, Snapshot, Walk, WalkDriver,
  },
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/durable_producer_queue_contract.qnt";
const SEED: &str = "0x434";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Qualifier {
  NoQualifier,
  Named,
}

impl From<Qualifier> for ConfirmationQualifier {
  fn from(qualifier: Qualifier) -> Self {
    match qualifier {
      | Qualifier::NoQualifier => NO_QUALIFIER.to_owned(),
      | Qualifier::Named => "named".to_owned(),
    }
  }
}

impl From<&ConfirmationQualifier> for Qualifier {
  fn from(name: &ConfirmationQualifier) -> Self {
    let named = |&qualifier: &Self| ConfirmationQualifier::from(qualifier) == *name;
    [Self::NoQualifier, Self::Named].into_iter().find(named).expect("a known qualifier")
  }
}

/// A message or a chunk in the queue. Its text is the one character that stands for `content`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Sent {
  pub(super) seq_nr: u64,
  pub(super) content: u8,
  pub(super) ack: bool,
  pub(super) qualifier: Qualifier,
  pub(super) timestamp_millis: i64,
  pub(super) is_first_chunk: bool,
  pub(super) is_last_chunk: bool,
}

impl From<&MessageSent<String>> for Sent {
  fn from(sent: &MessageSent<String>) -> Self {
    let text = match &sent.message {
      | MessageOrChunk::Message(message) => message.clone().into_bytes(),
      | MessageOrChunk::Chunk(chunk) => chunk.serialized.to_vec(),
    };
    let [content] = text[..] else { panic!("one character stands for the content: {text:?}") };
    Self {
      seq_nr: sent.seq_nr,
      content,
      ack: sent.ack,
      qualifier: (&sent.confirmation_qualifier).into(),
      timestamp_millis: sent.timestamp_millis,
      is_first_chunk: sent.is_first_chunk(),
      is_last_chunk: sent.is_last_chunk(),
    }
  }
}

impl From<Sent> for MessageSent<String> {
  /// A message in one piece is stored without chunks.
  fn from(sent: Sent) -> Self {
    let Sent { seq_nr, content, ack, qualifier, timestamp_millis, is_first_chunk, is_last_chunk } = sent;
    let text = char::from(content).to_string();
    if is_first_chunk && is_last_chunk {
      return Self::new(seq_nr, text, ack, qualifier, timestamp_millis);
    }
    Self::from_chunked(seq_nr, chunk(&text, is_first_chunk, is_last_chunk), ack, qualifier, timestamp_millis)
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Confirmation {
  seq_nr: u64,
  timestamp_millis: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Queue {
  pub(super) current_seq_nr: u64,
  pub(super) highest_confirmed_seq_nr: u64,
  pub(super) confirmed_seq_nr: BTreeMap<Qualifier, Confirmation>,
  pub(super) unconfirmed: Vec<Sent>,
}

impl From<&State<String>> for Queue {
  fn from(state: &State<String>) -> Self {
    let confirmation =
      |(name, &(seq_nr, timestamp_millis))| (Qualifier::from(name), Confirmation { seq_nr, timestamp_millis });
    Self {
      current_seq_nr: state.current_seq_nr,
      highest_confirmed_seq_nr: state.highest_confirmed_seq_nr,
      confirmed_seq_nr: state.confirmed_seq_nr.iter().map(confirmation).collect(),
      unconfirmed: state.unconfirmed.iter().map(Sent::from).collect(),
    }
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  queue: Queue,
  clock: u8,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  state: Observed,
}

struct QueueWalk {
  state: State<String>,
  /// Content and timestamp of the next message.
  clock: u8,
}

impl QueueWalk {
  fn change(&mut self, change: impl FnOnce(State<String>, i64) -> State<String>) {
    self.state = change(self.state.clone(), i64::from(self.clock));
    self.clock += 1;
  }
}

impl Walk for QueueWalk {
  type Observation = Observation;

  fn begin() -> Self {
    Self { state: State::empty(), clock: 1 }
  }

  fn perform(&mut self, action: &str) -> bool {
    if action != "dropPartial" {
      return false;
    }
    self.change(|state, _| state.cleanup_partial_chunked_messages());
    true
  }

  fn perform_step(&mut self, step: &dyn StepView) -> bool {
    match step.action_taken() {
      | "storeAny" => {
        let sent = Sent {
          seq_nr: pick(step, "seqNr"),
          content: self.clock,
          ack: false,
          qualifier: pick(step, "qualifier"),
          timestamp_millis: i64::from(self.clock),
          is_first_chunk: pick(step, "isFirst"),
          is_last_chunk: pick(step, "isLast"),
        };
        self.change(|state, _| state.add_message_sent(sent.into()));
      },
      | "confirmAny" => {
        let (seq_nr, qualifier) = (pick(step, "seqNr"), pick::<Qualifier>(step, "qualifier"));
        self.change(|state, now| state.confirmed(seq_nr, qualifier, now));
      },
      | "forgetAny" => {
        let qualifiers = pick::<BTreeSet<Qualifier>>(step, "qualifiers").into_iter().map(Into::into).collect();
        self.change(|state, _| state.cleanup(&qualifiers));
      },
      | action => return self.perform(action),
    }
    true
  }

  fn observe(&self) -> Observation {
    Observation { state: Observed { queue: (&self.state).into(), clock: self.clock } }
  }
}

impl Driver for WalkDriver<QueueWalk> {
  type State = Snapshot<Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str) -> Config<RunConfig> {
  Config {
    test_name: "durable_producer_queue_contract".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("durable_producer_queue_contract".to_owned()),
      init: None,
      step: None,
      max_samples: Some(16),
      max_steps: Some(24),
      seed: SEED.to_owned(),
    },
  }
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn run_mbt(mode: ReplayMode, spec: &str, driver: WalkDriver<QueueWalk>) -> Result {
  let config = config(spec);
  if mode == ReplayMode::Cache {
    return replay_cached(&config, driver);
  }
  run_test(driver, config)
}

fn assert_rejects_mutants(
  mode: ReplayMode,
  spec: &str,
  name: &str,
  from: &str,
  to: &str,
  driver: WalkDriver<QueueWalk>,
) -> Result {
  if mode == ReplayMode::Cache {
    return replay_cached_mutant(spec, name, driver);
  }
  let copy = mutant_copy(spec, from, to);
  run_mbt(mode, copy.path().to_str().expect("a UTF-8 path"), driver)
}

fn mutant(mode: ReplayMode, name: &str, from: &str, to: &str) -> Vec<Divergence<Observation>> {
  let (driver, judge) = WalkDriver::judging();
  let replayed = assert_rejects_mutants(mode, SPEC, name, from, to, driver);
  divergences(replayed, &judge)
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn the_queue_state_matches_quint() {
  run_mbt(from_env(), SPEC, WalkDriver::<QueueWalk>::default())
    .expect("the state matches durable_producer_queue_contract.qnt");
}

// DurableProducerQueue.scala:104-133
fn cleanup_goes_back(mode: ReplayMode) {
  for divergence in mutant(
    mode,
    "sequence_kept_after_cleanup",
    "{ ...queue, currentSeqNr: kept.currentSeqNr, unconfirmed: kept.unconfirmed }",
    "{ ...queue, unconfirmed: kept.unconfirmed }",
  ) {
    let (model, actual) = (divergence.model.state.queue, divergence.actual.state.queue);
    assert_eq!((divergence.action.as_str(), &model.unconfirmed), ("dropPartial", &actual.unconfirmed));
    assert_ne!(model.current_seq_nr, actual.current_seq_nr, "the runtime goes back to the last complete message");
  }
}

// DurableProducerQueue.scala:93
fn highest_confirmation_stays(mode: ReplayMode) {
  for divergence in mutant(
    mode,
    "highest_confirmation_lowered",
    "if (queue.highestConfirmedSeqNr > seqNr) queue.highestConfirmedSeqNr else seqNr,",
    "seqNr,",
  ) {
    let (model, actual) = (divergence.model.state.queue, divergence.actual.state.queue);
    assert_eq!((divergence.action.as_str(), &model.unconfirmed), ("confirmAny", &actual.unconfirmed));
    assert!(
      model.highest_confirmed_seq_nr < actual.highest_confirmed_seq_nr,
      "the runtime keeps the highest confirmation: {model:?} {actual:?}"
    );
  }
}

// DurableProducerQueue.scala:95
fn qualifiers_are_apart(mode: ReplayMode) {
  for divergence in mutant(
    mode,
    "qualifier_ignored",
    "queue.unconfirmed.select(sent => sent.qualifier != qualifier or sent.seqNr > seqNr)",
    "queue.unconfirmed.select(sent => sent.seqNr > seqNr)",
  ) {
    let (model, actual) = (divergence.model.state.queue, divergence.actual.state.queue);
    assert_eq!((divergence.action.as_str(), &model.confirmed_seq_nr), ("confirmAny", &actual.confirmed_seq_nr));
    let removed = actual.unconfirmed.iter().filter(|sent| !model.unconfirmed.contains(sent)).count();
    assert!(removed > 0, "the runtime keeps the messages of the other qualifier: {model:?} {actual:?}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_cleanup_that_keeps_the_next_sequence_of_a_dropped_message() {
  cleanup_goes_back(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_late_confirmation_that_lowers_the_highest_one() {
  highest_confirmation_stays(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_confirmation_that_removes_messages_of_another_qualifier() {
  qualifiers_are_apart(from_env());
}

#[test]
fn the_queue_state_matches_the_cached_walks() {
  run_mbt(ReplayMode::Cache, SPEC, WalkDriver::<QueueWalk>::default()).expect("the state matches the cached walks");
}

#[test]
fn the_queue_state_rejects_the_cached_mutants() {
  for rejects in [cleanup_goes_back, highest_confirmation_stays, qualifiers_are_apart] {
    rejects(ReplayMode::Cache);
  }
}
