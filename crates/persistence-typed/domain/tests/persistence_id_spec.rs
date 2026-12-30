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

//! `PersistenceIdSpec.scala:21-97`, one test for each case.

use fraktor_persistence_typed_domain::identity::{PersistenceId, PersistenceIdError, ReplicaId, ReplicationId};

fn unique(id: &str) -> PersistenceId {
  PersistenceId::of_unique_id(id).expect("an identifier")
}

/// `ReplicationId("SomeType", "abc", ReplicaId("A")).persistenceId`.
fn replica_pid() -> PersistenceId {
  ReplicationId::new("SomeType", "abc", ReplicaId::new("A")).expect("a replication id").persistence_id()
}

fn entity_id_refused(entity_id: &str, separator: &str) -> Result<PersistenceId, PersistenceIdError> {
  let (entity_id, separator) = (entity_id.to_owned(), separator.to_owned());
  Err(PersistenceIdError::EntityIdContainsSeparator { entity_id, separator })
}

fn hint_refused(entity_type_hint: &str, separator: &str) -> Result<PersistenceId, PersistenceIdError> {
  let (entity_type_hint, separator) = (entity_type_hint.to_owned(), separator.to_owned());
  Err(PersistenceIdError::EntityTypeHintContainsSeparator { entity_type_hint, separator })
}

/// `PersistenceIdSpec.scala:25-27`.
#[test]
fn use_bar_as_default_entity_id_separator_for_compatibility_with_lagoms_scaladsl() {
  assert_eq!(PersistenceId::of("MyType", "abc"), Ok(unique("MyType|abc")));
}

/// `PersistenceIdSpec.scala:29-31`.
#[test]
fn support_custom_separator_for_compatibility_with_lagoms_javadsl() {
  assert_eq!(PersistenceId::of_with_separator("MyType", "abc", ""), Ok(unique("MyTypeabc")));
}

/// `PersistenceIdSpec.scala:33-35`.
#[test]
fn support_custom_entity_id_separator_for_compatibility_with_other_naming() {
  assert_eq!(PersistenceId::of_with_separator("MyType", "abc", "#/#"), Ok(unique("MyType#/#abc")));
}

/// `PersistenceIdSpec.scala:37-41`.
#[test]
fn not_allow_bar_in_entity_type_name_because_it_is_the_default_separator() {
  assert_eq!(PersistenceId::of("Invalid | name", "abc"), hint_refused("Invalid | name", "|"));
}

/// `PersistenceIdSpec.scala:43-47`.
#[test]
fn not_allow_custom_separator_in_entity_type_name() {
  assert_eq!(PersistenceId::of_with_separator("Invalid name", "abc", " "), hint_refused("Invalid name", " "));
}

/// `PersistenceIdSpec.scala:49-53`.
#[test]
fn not_allow_bar_in_entity_id_because_it_is_the_default_separator() {
  assert_eq!(PersistenceId::of("SomeType", "A|B"), entity_id_refused("A|B", "|"));
}

/// `PersistenceIdSpec.scala:55-59`.
#[test]
fn not_allow_custom_separator_in_entity_id() {
  assert_eq!(PersistenceId::of_with_separator("SomeType", "A#B", "#"), entity_id_refused("A#B", "#"));
}

/// `PersistenceIdSpec.scala:61-65`.
#[test]
fn be_able_to_extract_entity_type_hint() {
  assert_eq!(PersistenceId::extract_entity_type("SomeType|abc"), Ok("SomeType"));
  assert_eq!(PersistenceId::extract_entity_type("abc"), Ok(""));
  assert_eq!(PersistenceId::of("SomeType", "abc").expect("an identifier").entity_type_hint(), Ok("SomeType"));
}

/// `PersistenceIdSpec.scala:67-72`.
#[test]
fn be_able_to_extract_entity_type_hint_from_replication_id() {
  let pid = replica_pid();
  assert_eq!(pid.entity_type_hint(), Ok("SomeType"));
  assert_eq!(PersistenceId::extract_entity_type(pid.id()), Ok("SomeType"));
}

/// `PersistenceIdSpec.scala:74-78`.
#[test]
fn be_able_to_extract_entity_id() {
  assert_eq!(PersistenceId::extract_entity_id("SomeType|abc"), Ok("abc"));
  assert_eq!(PersistenceId::extract_entity_id("abc"), Ok("abc"));
  assert_eq!(PersistenceId::of("SomeType", "abc").expect("an identifier").entity_id(), Ok("abc"));
}

/// `PersistenceIdSpec.scala:80-87`.
#[test]
fn extract_entity_type_hint_and_entity_id_via_unapply() {
  assert_eq!(PersistenceId::of("SomeType", "abc").expect("an identifier").parts(), Ok(("SomeType", "abc")));
}

/// `PersistenceIdSpec.scala:89-94`.
#[test]
fn be_able_to_extract_entity_id_from_replication_id() {
  let pid = replica_pid();
  assert_eq!(pid.entity_id(), Ok("abc"));
  assert_eq!(PersistenceId::extract_entity_id(pid.id()), Ok("abc"));
}
