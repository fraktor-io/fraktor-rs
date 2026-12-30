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

//! 1:1 MBT replay of `crates/persistence-typed/domain/specs/interface/persistence_id_contract.qnt` against
//! `PersistenceId` (`PersistenceId.scala`) and `ReplicationId` (`ReplicationId.scala`), plus negative controls. The replay lives here because the domain
//! crate has no dependencies.

use fraktor_persistence_typed_domain::identity::{PersistenceId, PersistenceIdError, ReplicaId, ReplicationId};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{pick, replay_cached, replay_mbt, run_mbt, ReplayDriver};

const SPEC: &str = "../domain/specs/interface/persistence_id_contract.qnt";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Sign {
  LetterA,
  LetterB,
  Hash,
  Space,
}

const SIGNS: &[(Sign, char)] = &[(Sign::LetterA, 'a'), (Sign::LetterB, 'b'), (Sign::Hash, '#'), (Sign::Space, ' ')];

type Part = Vec<Sign>;
/// A text as the list of its parts between the default separator.
type Text = Vec<Part>;

fn written(text: &Text) -> String {
  let character = |sign: &Sign| SIGNS.iter().find(|(known, _)| known == sign).expect("a sign of the model").1;
  let parts: Vec<String> = text.iter().map(|part| part.iter().map(character).collect()).collect();
  parts.join("|")
}

fn part(text: &str) -> Part {
  let sign = |character| SIGNS.iter().find(|(_, known)| *known == character).expect("a character of the model").0;
  text.chars().map(sign).collect()
}

fn text(written: &str) -> Text {
  written.split('|').map(part).collect()
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Separator {
  #[serde(rename = "DefaultSeparator")]
  Default,
  #[serde(rename = "HashSeparator")]
  Hash,
  #[serde(rename = "EmptySeparator")]
  Empty,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Refusal {
  #[default]
  Accepted,
  EntityIdRefused,
  EntityTypeHintRefused,
  ReplicaIdRefused,
  BlankRefused,
}

impl From<PersistenceIdError> for Refusal {
  fn from(error: PersistenceIdError) -> Self {
    match error {
      | PersistenceIdError::Empty => Self::BlankRefused,
      | PersistenceIdError::EntityIdContainsSeparator { .. } => Self::EntityIdRefused,
      | PersistenceIdError::EntityTypeHintContainsSeparator { .. } => Self::EntityTypeHintRefused,
      | PersistenceIdError::ReplicaIdContainsSeparator { .. } => Self::ReplicaIdRefused,
      | PersistenceIdError::InvalidReplicationId { .. } => {
        panic!("no call of the model reads a replication id: {error}")
      },
    }
  }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Reading {
  #[default]
  Unreadable,
  #[serde(rename_all = "camelCase")]
  Readable { entity_type_hint: Part, entity_id: Text },
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Replication {
  #[default]
  NoReplication,
  #[serde(rename_all = "camelCase")]
  Replicated { type_name: Part, entity_id: Part, replica_id: Part },
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Observation {
  id: Text,
  refusal: Refusal,
  reading: Reading,
  is_replication_id: bool,
  replication: Replication,
}

impl From<Result<PersistenceId, PersistenceIdError>> for Observation {
  fn from(made: Result<PersistenceId, PersistenceIdError>) -> Self {
    let id = match made {
      | Ok(id) => id,
      | Err(error) => return Self { refusal: error.into(), ..Self::default() },
    };
    let extracted = (PersistenceId::extract_entity_type(id.id()), PersistenceId::extract_entity_id(id.id()));
    assert_eq!((id.entity_type_hint(), id.entity_id()), extracted);
    let reading = match id.parts() {
      | Ok((hint, entity)) => Reading::Readable { entity_type_hint: part(hint), entity_id: text(entity) },
      | Err(error) => {
        assert_eq!(error, PersistenceIdError::InvalidReplicationId { id: id.id().to_owned() });
        Reading::Unreadable
      },
    };
    let replication = ReplicationId::from_string(id.id()).map_or(Replication::NoReplication, |replica| {
      let [type_name, entity_id, replica_id] =
        [replica.type_name(), replica.entity_id(), replica.replica_id().id()].map(part);
      Replication::Replicated { type_name, entity_id, replica_id }
    });
    Self {
      id: text(id.id()),
      refusal: Refusal::Accepted,
      reading,
      is_replication_id: ReplicationId::is_replication_id(id.id()),
      replication,
    }
  }
}

struct IdentifierDriver(Observation);

impl IdentifierDriver {
  fn new() -> Self {
    Self(Observation::default())
  }
}

fn join_parts(hint: &str, entity: &str, separator: Separator) -> Result<PersistenceId, PersistenceIdError> {
  match separator {
    | Separator::Default => PersistenceId::of(hint, entity),
    | Separator::Hash => PersistenceId::of_with_separator(hint, entity, "#"),
    | Separator::Empty => PersistenceId::of_with_separator(hint, entity, ""),
  }
}

impl ItfReplayDriver for IdentifierDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let input = |name| written(&pick(step, name));
    let replica = |name| ReplicaId::new(input(name));
    let made = match step.action_taken() {
      | "Init" => {
        *self = Self::new();
        return Ok(());
      },
      | "JoinParts" => join_parts(&input("entityTypeHint"), &input("entityId"), pick(step, "separator")),
      | "TakeUniqueId" => PersistenceId::of_unique_id(input("id")),
      | "JoinReplica" => ReplicationId::new(input("typeName"), input("entityId"), replica("replicaId"))
        .map(|replica| replica.persistence_id()),
      | "ChangeReplica" => ReplicationId::from_string(&written(&self.0.id))
        .expect("the identifier of a replica")
        .with_replica(replica("replicaId"))
        .map(|replica| replica.persistence_id()),
      | other => panic!("unknown call {other}"),
    };
    self.0 = made.into();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.clone())
  }
}

impl Driver for IdentifierDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<IdentifierDriver> for Observation {
  fn from_driver(driver: &IdentifierDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl ReplayDriver for IdentifierDriver {}

/// Each run of the spec with its number of states.
const RUNS: &[(&str, usize)] =
  &[("joinedPartsTest", 6), ("reservedPartsTest", 6), ("readPartsTest", 8), ("blankIdsTest", 4), ("replicasTest", 7)];

/// Each run that breaks one rule of the spec, with the first field in which the product differs.
const BROKEN_RUNS: &[(&str, &str)] = &[
  (
    "mutantHintIsCheckedFirstTest",
    r#"step 1 JoinParts.refusal: expected {"tag":"EntityTypeHintRefused"}, got {"tag":"EntityIdRefused"}"#,
  ),
  (
    "mutantEmptySeparatorIsReservedTest",
    r#"step 1 JoinParts.id: expected [], got [[{"tag":"LetterA"},{"tag":"LetterB"}]]"#,
  ),
  ("mutantSpacesAreAcceptedTest", r#"step 1 TakeUniqueId.id: expected [[{"tag":"Space"},{"tag":"Space"}]], got []"#),
  (
    "mutantReplicaStaysInEntityIdTest",
    r#"step 1 TakeUniqueId.reading: expected {"tag":"Readable","value":{"entityId":[[{"tag":"LetterB"}],[{"tag":"LetterA"}]],"entityTypeHint":[{"tag":"LetterA"}]}}, got {"tag":"Readable","value":{"entityId":[[{"tag":"LetterB"}]],"entityTypeHint":[{"tag":"LetterA"}]}}"#,
  ),
  (
    "mutantEmptyReplicaIsReadTest",
    r#"step 1 TakeUniqueId.reading: expected {"tag":"Readable","value":{"entityId":[[{"tag":"LetterB"}]],"entityTypeHint":[{"tag":"LetterA"}]}}, got {"tag":"Unreadable"}"#,
  ),
  (
    "mutantLastSeparatorCountsTest",
    r#"step 1 TakeUniqueId.replication: expected {"tag":"NoReplication"}, got {"tag":"Replicated","value":{"entityId":[{"tag":"LetterB"}],"replicaId":[{"tag":"LetterA"}],"typeName":[{"tag":"LetterA"}]}}"#,
  ),
  (
    "mutantReplicaIdIsNotCheckedTest",
    r#"step 1 JoinReplica.id: expected [[{"tag":"LetterA"}],[{"tag":"LetterB"}],[{"tag":"LetterA"}],[{"tag":"LetterB"}]], got []"#,
  ),
];

fn assert_rejects_broken_runs(replay: impl Fn(&str) -> Result<usize, String>) {
  for (run, divergence) in BROKEN_RUNS {
    assert_eq!(replay(run), Err(format!("{run} {divergence}")));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_id_replays_all_runs() {
  replay_mbt(SPEC, RUNS, IdentifierDriver::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_id_rejects_broken_runs() {
  assert_rejects_broken_runs(|run| run_mbt(SPEC, run, IdentifierDriver::new()));
}

#[test]
fn persistence_id_matches_the_cached_runs() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, IdentifierDriver::new()), Ok(*states), "{run}");
  }
}

#[test]
fn persistence_id_rejects_each_cached_broken_run() {
  assert_rejects_broken_runs(|run| replay_cached(SPEC, run, IdentifierDriver::new()));
}
