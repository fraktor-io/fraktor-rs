// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
