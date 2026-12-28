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

//! Crash-safe file-based durable state store implementing [`DurableStateStorePort`].

use std::{
  fs,
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_kernel_domain::DurableStateRevision;
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};

use crate::{
  driver::{BlockingPortFuture, SerializedFileWork},
  storage::atomic_io::{
    atomic_write_file, cleanup_temp_files, decode_single_frame, encode_entity_key, encode_frame, invalid, sync_dir,
    write_bytes, write_str, Cursor, RootLock,
  },
};

#[cfg(test)]
#[path = "file_durable_state_store_test.rs"]
mod tests;

const STATE_MAGIC: [u8; 4] = *b"DS01";

struct StoredSlot {
  persistence_id: String,
  record: Option<DurableStateRecord>,
  revision: u64,
}

struct FileDurableStateCore {
  root_lock: RootLock,
  pending_dir_sync: AtomicBool,
}

/// Crash-safe file-based [`DurableStateStorePort`] enforcing optimistic CAS revisions and
/// preserving deletion tombstones across restarts.
///
/// Every call runs on the dispatcher that the store was opened with, one at a time and in order,
/// because an update reads the stored revision before it writes the next one (#3011).
pub struct FileDurableStateStore {
  core: Arc<FileDurableStateCore>,
  calls: Arc<dyn TaskExecutor>,
}

impl FileDurableStateStore {
  /// Opens or initializes a durable state store rooted at `root`, acquiring exclusive root
  /// ownership and removing leftover `.tmp` files. Every later call does its file work on
  /// `dispatcher`.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if `root` is already open by another handle, cannot be created or
  /// cleaned up.
  pub fn open(root: impl AsRef<Path>, dispatcher: Arc<dyn TaskExecutor>) -> io::Result<Self> {
    let root_lock = RootLock::acquire(root.as_ref())?;
    let canonical = root_lock.canonical_root();
    cleanup_temp_files(canonical)?;
    sync_dir(canonical)?;
    let core = FileDurableStateCore { root_lock, pending_dir_sync: AtomicBool::new(false) };
    Ok(Self { core: Arc::new(core), calls: Arc::new(SerializedFileWork::new(dispatcher)) })
  }

  /// Returns the canonical root directory backing this durable state store.
  #[must_use]
  pub fn root_dir(&self) -> &Path {
    self.core.root()
  }
}

impl FileDurableStateCore {
  fn root(&self) -> &Path {
    self.root_lock.canonical_root()
  }

  fn state_path(&self, pid: &str) -> PathBuf {
    self.root().join(format!("d_{}.state", encode_entity_key(pid)))
  }

  fn load_slot(&self, pid: &str) -> Result<StoredSlot, DurableStateError> {
    let bytes = match fs::read(self.state_path(pid)) {
      | Ok(data) => data,
      | Err(err) if err.kind() == ErrorKind::NotFound => {
        return Ok(StoredSlot { persistence_id: pid.to_owned(), record: None, revision: 0 })
      },
      | Err(err) => return Err(io_err(err)),
    };
    let slot = decode_slot(&bytes).map_err(io_err)?;
    if slot.persistence_id != pid {
      return Err(DurableStateError::IoFailure("durable state persistence_id mismatch".into()));
    }
    Ok(slot)
  }

  fn has_pending_dir_sync(&self) -> bool {
    self.pending_dir_sync.load(Ordering::Acquire)
  }

  fn flush_pending_dir_sync(&self, sync_parent: impl FnOnce(&Path) -> io::Result<()>) -> Result<(), DurableStateError> {
    if self.has_pending_dir_sync() {
      sync_parent(self.root()).map_err(io_err)?;
      self.pending_dir_sync.store(false, Ordering::Release);
    }
    Ok(())
  }

  fn exec_get(&self, pid: &str) -> Result<(Option<DurableStateRecord>, u64), DurableStateError> {
    self.exec_get_with(pid, sync_dir)
  }

  fn exec_get_with(
    &self,
    pid: &str,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(Option<DurableStateRecord>, u64), DurableStateError> {
    self.flush_pending_dir_sync(sync_parent)?;
    let slot = self.load_slot(pid)?;
    Ok((slot.record, slot.revision))
  }

  fn exec_upsert(&self, record: DurableStateRecord) -> Result<(), DurableStateError> {
    self.exec_upsert_with(record, sync_dir)
  }

  fn exec_upsert_with(
    &self,
    record: DurableStateRecord,
    mut sync_parent: impl FnMut(&Path) -> io::Result<()>,
  ) -> Result<(), DurableStateError> {
    self.flush_pending_dir_sync(&mut sync_parent)?;
    let current = DurableStateRevision::new(self.load_slot(&record.persistence_id)?.revision);
    let expected =
      current.next().ok_or_else(|| DurableStateError::Rejected("durable state revision exhausted".into()))?;
    if !current.accepts(DurableStateRevision::new(record.revision)) {
      return Err(DurableStateError::RevisionConflict { expected: expected.value(), actual: record.revision });
    }
    let bytes = encode_slot(&record.persistence_id, expected.value(), Some(&record)).map_err(io_err)?;
    self.pending_dir_sync.store(true, Ordering::Release);
    atomic_write_file(self.root(), &self.state_path(&record.persistence_id), &bytes, sync_parent).map_err(io_err)?;
    self.pending_dir_sync.store(false, Ordering::Release);
    Ok(())
  }

  fn exec_delete(&self, pid: &str, expected_rev: Option<u64>) -> Result<(), DurableStateError> {
    self.exec_delete_with(pid, expected_rev, sync_dir)
  }

  fn exec_delete_with(
    &self,
    pid: &str,
    expected_rev: Option<u64>,
    mut sync_parent: impl FnMut(&Path) -> io::Result<()>,
  ) -> Result<(), DurableStateError> {
    self.flush_pending_dir_sync(&mut sync_parent)?;
    let current = DurableStateRevision::new(self.load_slot(pid)?.revision);
    let expected =
      current.next().ok_or_else(|| DurableStateError::Rejected("durable state revision exhausted".into()))?;
    if let Some(actual) = expected_rev.filter(|rev| !current.accepts(DurableStateRevision::new(*rev))) {
      return Err(DurableStateError::RevisionConflict { expected: expected.value(), actual });
    }
    let bytes = encode_slot(pid, expected.value(), None).map_err(io_err)?;
    self.pending_dir_sync.store(true, Ordering::Release);
    atomic_write_file(self.root(), &self.state_path(pid), &bytes, sync_parent).map_err(io_err)?;
    self.pending_dir_sync.store(false, Ordering::Release);
    Ok(())
  }
}

impl DurableStateStorePort for FileDurableStateStore {
  type GetFuture<'a> = BlockingPortFuture<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = BlockingPortFuture<Result<(), DurableStateError>>;
  type DeleteFuture<'a> = BlockingPortFuture<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, pid: &'a str) -> Self::GetFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(
      Arc::clone(&self.calls),
      move || core.exec_get(&pid),
      |msg| Err(DurableStateError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    let core = Arc::clone(&self.core);
    BlockingPortFuture::new(
      Arc::clone(&self.calls),
      move || core.exec_upsert(record),
      |msg| Err(DurableStateError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn delete_object<'a>(&'a self, pid: &'a str, expected_rev: Option<u64>) -> Self::DeleteFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(
      Arc::clone(&self.calls),
      move || core.exec_delete(&pid, expected_rev),
      |msg| Err(DurableStateError::IoFailure(msg.into_boxed_str())),
    )
  }
}

fn encode_slot(pid: &str, revision: u64, record: Option<&DurableStateRecord>) -> io::Result<Vec<u8>> {
  let mut body = Vec::new();
  write_str(&mut body, pid)?;
  body.extend_from_slice(&revision.to_le_bytes());
  match record {
    | Some(rec) => {
      body.push(1);
      write_bytes(&mut body, &rec.payload)?;
      body.extend_from_slice(&rec.serializer_id.to_le_bytes());
      write_str(&mut body, &rec.manifest)?;
      write_str(&mut body, &rec.tag)?;
      body.extend_from_slice(&rec.timestamp_millis.to_le_bytes());
    },
    | None => body.push(0),
  }
  encode_frame(STATE_MAGIC, &body)
}

fn decode_slot(bytes: &[u8]) -> io::Result<StoredSlot> {
  let mut c = Cursor::new(decode_single_frame(STATE_MAGIC, bytes)?);
  let (persistence_id, revision) = (c.read_str()?, c.read_u64()?);
  let record = match c.read_u8()? {
    | 0 => None,
    | 1 => Some(DurableStateRecord {
      persistence_id: persistence_id.clone(),
      revision,
      payload: c.read_bytes()?,
      serializer_id: c.read_i32()?,
      manifest: c.read_str()?,
      tag: c.read_str()?,
      timestamp_millis: c.read_u64()?,
    }),
    | _ => return Err(invalid("invalid durable state presence flag")),
  };
  if !c.is_exhausted() {
    return Err(invalid("trailing bytes in durable state file"));
  }
  Ok(StoredSlot { persistence_id, record, revision })
}

fn io_err(err: io::Error) -> DurableStateError {
  DurableStateError::IoFailure(err.to_string().into_boxed_str())
}
