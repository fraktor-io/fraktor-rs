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

use alloc::string::{String, ToString};

use super::{PersistenceId, PersistenceIdError, ReplicaId, ReplicationId};

fn invalid(id: &str) -> PersistenceIdError {
  PersistenceIdError::InvalidReplicationId { id: String::from(id) }
}

fn parts(id: &str) -> Result<(String, String), PersistenceIdError> {
  let hint = PersistenceId::extract_entity_type(id)?;
  Ok((hint.to_string(), PersistenceId::extract_entity_id(id)?.to_string()))
}

#[test]
fn an_identifier_needs_a_character_above_the_space() {
  for blank in ["", " ", "\t\n\u{1}\u{20}"] {
    assert_eq!(PersistenceId::of_unique_id(blank), Err(PersistenceIdError::Empty));
    assert_eq!(PersistenceId::of_with_separator(blank, blank, ""), Err(PersistenceIdError::Empty));
  }
  // `String.trim` keeps these two, although they are white space.
  for kept in ["\u{a0}", "\u{3000}"] {
    assert_eq!(PersistenceId::of_unique_id(kept).expect("an identifier").id(), kept);
  }
  // Pekko accepts empty parts, because the separator is enough.
  assert_eq!(PersistenceId::of("", "").expect("an identifier").id(), "|");
}

#[test]
fn the_entity_id_is_checked_before_the_entity_type_hint() {
  let refused = PersistenceId::of_with_separator("a##", "##b", "##").expect_err("both contain the separator");
  assert_eq!(refused.to_string(), "entityId [##b] contains [##] which is a reserved character");
  let refused = PersistenceId::of_with_separator("a##", "#b", "##").expect_err("the hint contains the separator");
  assert_eq!(refused.to_string(), "entityTypeHint [a##] contains [##] which is a reserved character");
  assert_eq!(PersistenceId::of_with_separator("a#", "#b", "##").expect("an identifier").id(), "a####b");
}

#[test]
fn a_text_is_cut_at_its_first_separator_unless_it_has_two() {
  for (id, hint, entity_id) in [
    ("", "", ""),
    ("|", "", ""),
    ("a|", "a", ""),
    ("|b", "", "b"),
    ("a||c", "a", ""),
    ("||c", "", ""),
    ("a|b|c", "a", "b"),
    ("a|b|c|", "a", "b|c|"),
    ("|||", "", "||"),
    ("型|番|京", "型", "番"),
  ] {
    assert_eq!(parts(id), Ok((hint.to_string(), entity_id.to_string())), "{id}");
  }
  for id in ["||", "a||", "a|b|"] {
    assert_eq!(parts(id), Err(invalid(id)));
    assert!(ReplicationId::is_replication_id(id));
  }
  assert_eq!(invalid("a|b|").to_string(), "requirement failed: invalid replication id a|b|");
}

#[test]
fn a_replication_id_is_read_without_the_separators_at_its_end() {
  for (id, first, second, third) in [("a|b|c", "a", "b", "c"), ("a|b|c||", "a", "b", "c"), ("||c", "", "", "c")] {
    let read = ReplicationId::from_string(id).expect("a replication id");
    assert_eq!((read.type_name(), read.entity_id(), read.replica_id().id()), (first, second, third));
  }
  for id in ["", "a", "a|b", "a|b|", "a|b||", "|||", "a|b|c|d"] {
    assert_eq!(ReplicationId::from_string(id).expect_err("no replication id"), invalid(id));
  }
}

#[test]
fn a_replication_id_refuses_a_separator_in_each_part() {
  let of = |hint: &str, id: &str, replica: &str| ReplicationId::new(hint, id, ReplicaId::new(replica));
  for (refused, message) in [
    (of("a|", "|b", "|c"), "entityTypeHint [a|] contains [|] which is a reserved character"),
    (of("a", "|b", "|c"), "entityId [|b] contains [|] which is a reserved character"),
    (of("a", "b", "|c"), "replicaId [|c] contains [|] which is a reserved character"),
  ] {
    assert_eq!(refused.expect_err("a separator in a part").to_string(), message);
  }
}

#[test]
fn another_replica_keeps_the_entity() {
  let first = ReplicationId::new("Cart", "1", ReplicaId::new("A")).expect("a replication id");
  let second = first.with_replica(ReplicaId::new("B")).expect("a replication id");
  assert_eq!(second.to_string(), "ReplicationId(Cart, 1, ReplicaId(B))");
  assert_eq!(second.persistence_id().to_string(), "PersistenceId(Cart|1|B)");
  assert_eq!(String::from(first.persistence_id()), "Cart|1|A");
  assert!(first.with_replica(ReplicaId::new("|")).is_err());
}
