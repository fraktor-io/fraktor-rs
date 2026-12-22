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

use std::{
  env, fs,
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use super::{ensure_dir_durable_with, sync_dir};

static NEXT_TEST_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-atomic-io-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

#[test]
fn retry_after_failed_ancestor_sync_still_syncs_new_and_existing_ancestors() {
  let temp = TempDir::new("retry-ancestor-sync");
  let existing = temp.path().join("existing");
  fs::create_dir_all(&existing).expect("create existing dir");
  let canonical_existing = fs::canonicalize(&existing).expect("canonicalize existing");
  let canonical_new = canonical_existing.join("new");
  let canonical_root = canonical_new.join("root");
  let root = existing.join("new").join("root");

  let mut first_synced = Vec::new();
  let first_err = ensure_dir_durable_with(&root, |dir| {
    first_synced.push(dir.to_path_buf());
    if dir == canonical_new {
      return Err(io::Error::other("simulated sync_dir failure on new"));
    }
    sync_dir(dir)
  })
  .expect_err("first open must fail when syncing newly created ancestor fails");
  assert_eq!(first_err.kind(), ErrorKind::Other);
  assert!(root.is_dir(), "create_dir_all leaves directories present after sync failure");
  assert!(first_synced.contains(&canonical_root));
  assert!(first_synced.contains(&canonical_new));
  assert!(!first_synced.contains(&canonical_existing));

  let mut second_synced = Vec::new();
  let second_err = ensure_dir_durable_with(&root, |dir| {
    second_synced.push(dir.to_path_buf());
    if dir == canonical_new {
      return Err(io::Error::new(ErrorKind::PermissionDenied, "simulated persistent permission failure on new"));
    }
    sync_dir(dir)
  })
  .expect_err("retry must not ignore permission failure on pending required ancestor");
  assert_eq!(second_err.kind(), ErrorKind::PermissionDenied);
  assert!(second_synced.contains(&canonical_new));

  let mut retry_synced = Vec::new();
  ensure_dir_durable_with(&root, |dir| {
    retry_synced.push(dir.to_path_buf());
    sync_dir(dir)
  })
  .expect("retry succeeds once all ancestor syncs succeed");
  assert!(retry_synced.contains(&canonical_root));
  assert!(retry_synced.contains(&canonical_new));
  assert!(retry_synced.contains(&canonical_existing));
}

#[test]
fn existing_directory_still_syncs_ancestors_without_prior_process_state() {
  let temp = TempDir::new("cold-existing-ancestor-sync");
  let existing = temp.path().join("existing");
  let root = existing.join("new").join("root");
  fs::create_dir_all(&root).expect("pre-create nested directory");
  let canonical_existing = fs::canonicalize(&existing).expect("canonicalize existing");
  let canonical_new = canonical_existing.join("new");
  let canonical_root = canonical_new.join("root");

  let err = ensure_dir_durable_with(&root, |dir| {
    if dir == canonical_new {
      return Err(io::Error::other("simulated EIO on existing ancestor"));
    }
    sync_dir(dir)
  })
  .expect_err("cold open must propagate real I/O errors when syncing ancestors");
  assert_eq!(err.kind(), ErrorKind::Other);

  let mut synced = Vec::new();
  ensure_dir_durable_with(&root, |dir| {
    synced.push(dir.to_path_buf());
    sync_dir(dir)
  })
  .expect("cold open succeeds and syncs ancestor chain");
  assert!(synced.contains(&canonical_root));
  assert!(synced.contains(&canonical_new));
  assert!(synced.contains(&canonical_existing));
}

#[test]
fn tolerates_permission_denied_on_non_required_system_ancestor() {
  let temp = TempDir::new("system-ancestor-boundary");
  let existing = temp.path().join("existing");
  fs::create_dir_all(&existing).expect("create existing dir");
  let canonical_existing = fs::canonicalize(&existing).expect("canonicalize existing");
  let canonical_new = canonical_existing.join("new");
  let canonical_root = canonical_new.join("root");
  let restricted_parent = canonical_existing.parent().expect("existing parent").to_path_buf();
  let root = existing.join("new").join("root");

  let mut synced = Vec::new();
  ensure_dir_durable_with(&root, |dir| {
    if dir == restricted_parent {
      return Err(io::Error::new(ErrorKind::PermissionDenied, "simulated execute-only parent"));
    }
    synced.push(dir.to_path_buf());
    sync_dir(dir)
  })
  .expect("execute-only ancestor above created tree should stop walk cleanly");
  assert!(synced.contains(&canonical_root));
  assert!(synced.contains(&canonical_new));
  assert!(synced.contains(&canonical_existing));
  assert!(!synced.contains(&restricted_parent));
}
