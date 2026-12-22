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

use super::PersistenceMode;

#[test]
fn only_persisted_mode_writes_the_journal() {
  assert!(PersistenceMode::Persisted.writes_journal());
  assert!(!PersistenceMode::Ephemeral.writes_journal());
  assert!(!PersistenceMode::Deferred.writes_journal());
}

#[test]
fn deferred_mode_retains_no_write() {
  assert!(PersistenceMode::Persisted.retains_writes());
  assert!(PersistenceMode::Ephemeral.retains_writes());
  assert!(!PersistenceMode::Deferred.retains_writes());
}
