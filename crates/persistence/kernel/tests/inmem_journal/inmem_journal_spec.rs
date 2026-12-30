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

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala`.
//!
//! Both cases are ported here.

use fraktor_persistence_kernel::extension::PersistenceSetup;

use crate::inmem_journal_support::{expect_delete, expect_write, inmem_spec, persistent_actor, Cmd, Delete};

// InmemJournal must: publish writes
#[test]
fn an_inmem_journal_publishes_writes() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(Cmd("A"), spec.test_actor());
  p1.tell(Cmd("B"), spec.test_actor());
  expect_write(&mut spec, "A", "p1", 1);
  expect_write(&mut spec, "B", "p1", 2);
}

// InmemJournal must: publish deletes
#[test]
fn an_inmem_journal_publishes_deletes() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  let p1 = persistent_actor(&mut spec, "p2");
  p1.tell(Cmd("A"), spec.test_actor());
  p1.tell(Cmd("B"), spec.test_actor());
  p1.tell(Cmd("C"), spec.test_actor());
  p1.tell(Delete(2), spec.test_actor());
  expect_write(&mut spec, "A", "p2", 1);
  expect_write(&mut spec, "B", "p2", 2);
  expect_write(&mut spec, "C", "p2", 3);
  expect_delete(&mut spec, "p2", 2);
}
