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
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_domain::DurableStateRevision;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  read_journal::{QueryPage, ReadJournalChange, ReadJournalError, ReadJournalOffset},
};

use crate::{
  driver::{BlockingPortFuture, SerializedFileWork},
  storage::{
    atomic_io::{
      atomic_write_file, cleanup_temp_files, decode_single_frame, encode_entity_key, encode_frame, invalid, sync_dir,
      write_bytes, write_str, Cursor, RootLock,
    },
    change_index::ChangeIndex,
    tag_index::Window,
  },
};

#[cfg(test)]
#[path = "file_durable_state_store_test.rs"]
mod tests;

/// Version 2 stores the global offset of each change, and the tag and the time of a deletion.
const STATE_MAGIC: [u8; 4] = *b"DS02";
const NEVER_STORED: u8 = 0;
const STORED: u8 = 1;
const DELETED: u8 = 2;

enum SlotState {
  /// Nothing was ever stored, so a deletion is no change of any tag
  /// (`PersistenceTestKitDurableStateStore.scala:85-97`).
  NeverStored,
  Stored(DurableStateRecord),
  Deleted {
    tag: String,
    timestamp_millis: u64,
  },
}

struct StoredSlot {
  persistence_id: String,
  revision: u64,
  offset: u64,
  state: SlotState,
}

impl StoredSlot {
  fn tag(&self) -> Option<&str> {
    match &self.state {
      | SlotState::NeverStored => None,
      | SlotState::Stored(record) => Some(&record.tag),
      | SlotState::Deleted { tag, .. } => Some(tag),
    }
  }

  fn into_record(self) -> Option<DurableStateRecord> {
    match self.state {
      | SlotState::Stored(record) => Some(record),
      | SlotState::NeverStored | SlotState::Deleted { .. } => None,
    }
  }

  fn into_change(self) -> Option<ReadJournalChange> {
    let deletion = ReadJournalChange {
      offset: ReadJournalOffset::from_position(self.offset),
      persistence_id: self.persistence_id,
      revision: self.revision,
      payload: None,
      serializer_id: 0,
      manifest: String::new(),
      tag: String::new(),
      timestamp_millis: 0,
    };
    match self.state {
      | SlotState::NeverStored => None,
      | SlotState::Deleted { tag, timestamp_millis } => Some(ReadJournalChange { tag, timestamp_millis, ..deletion }),
      | SlotState::Stored(record) => Some(ReadJournalChange {
        payload: Some(record.payload),
        serializer_id: record.serializer_id,
        manifest: record.manifest,
        tag: record.tag,
        timestamp_millis: record.timestamp_millis,
        ..deletion
      }),
    }
  }
}

pub(crate) struct FileDurableStateCore {
  root_lock: RootLock,
  /// The persistence ID whose file has changed without a sync of the directory. The index still holds its
  /// change before that.
  pending_dir_sync: Mutex<Option<String>>,
  /// Holds synced changes only. Never locked during file work.
  index: Mutex<ChangeIndex>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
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
  /// cleaned up, or if a state file cannot be read. The next global offset is unknown then.
  pub fn open(root: impl AsRef<Path>, dispatcher: Arc<dyn TaskExecutor>) -> io::Result<Self> {
    let root_lock = RootLock::acquire(root.as_ref())?;
    let canonical = root_lock.canonical_root();
    cleanup_temp_files(canonical)?;
    sync_dir(canonical)?;
    let index = Mutex::new(read_index(canonical)?);
    let core = FileDurableStateCore { root_lock, pending_dir_sync: Mutex::new(None), index };
    Ok(Self { core: Arc::new(core), calls: Arc::new(SerializedFileWork::new(dispatcher)) })
  }

  /// Returns the canonical root directory backing this durable state store.
  #[must_use]
  pub fn root_dir(&self) -> &Path {
    self.core.root()
  }

  /// The storage for a reader that takes no root lock.
  pub(crate) fn read_side(&self) -> Arc<FileDurableStateCore> {
    Arc::clone(&self.core)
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
        return Ok(StoredSlot { persistence_id: pid.to_owned(), revision: 0, offset: 0, state: SlotState::NeverStored })
      },
      | Err(err) => return Err(io_err(err)),
    };
    let slot = decode_slot(&bytes).map_err(io_err)?;
    if slot.persistence_id != pid {
      return Err(DurableStateError::IoFailure("durable state persistence_id mismatch".into()));
    }
    Ok(slot)
  }

  fn pending_dir_sync(&self) -> Option<String> {
    locked(&self.pending_dir_sync).clone()
  }

  /// Completes the sync that a failed write has left. Its file holds the new change or the old one,
  /// so the index takes the change from there.
  fn flush_pending_dir_sync(&self, sync_parent: impl FnOnce(&Path) -> io::Result<()>) -> Result<(), DurableStateError> {
    if let Some(pid) = self.pending_dir_sync() {
      sync_parent(self.root()).map_err(io_err)?;
      self.publish(&self.load_slot(&pid)?);
      *locked(&self.pending_dir_sync) = None;
    }
    Ok(())
  }

  fn publish(&self, slot: &StoredSlot) {
    if let Some(tag) = slot.tag() {
      locked(&self.index).publish(&slot.persistence_id, slot.offset, tag);
    }
  }

  fn store_slot(
    &self,
    slot: &StoredSlot,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), DurableStateError> {
    let bytes = encode_slot(slot).map_err(io_err)?;
    *locked(&self.pending_dir_sync) = Some(slot.persistence_id.clone());
    atomic_write_file(self.root(), &self.state_path(&slot.persistence_id), &bytes, sync_parent).map_err(io_err)?;
    self.publish(slot);
    *locked(&self.pending_dir_sync) = None;
    Ok(())
  }

  fn next_offset(&self) -> Result<u64, DurableStateError> {
    let offset = locked(&self.index).reserve();
    offset.ok_or_else(|| DurableStateError::Rejected("durable state offsets exhausted".into()))
  }

  /// Reads the most recent change of each state with `tag`, without a lock.
  ///
  /// A file that holds another change than the index has named was written since. That change follows
  /// all others, so the next page has it. Only the end of the index ends a query.
  pub(crate) fn query_changes(
    &self,
    tag: &str,
    mut window: Window,
  ) -> Result<QueryPage<ReadJournalChange, ReadJournalOffset>, ReadJournalError> {
    let (mut found, highest) = {
      let index = locked(&self.index);
      let highest = index.highest(tag);
      window.to = window.to.min(highest);
      (index.select(tag, window), highest)
    };
    let mut rows = Vec::new();
    while let Some((last, _)) = found.last().filter(|_| rows.is_empty()) {
      window.after = *last;
      for (offset, pid) in &found {
        let slot = self.load_slot(pid).map_err(|err| ReadJournalError::IoFailure(err.to_string().into_boxed_str()))?;
        if slot.offset == *offset {
          rows.extend(slot.into_change());
        }
      }
      found = locked(&self.index).select(tag, window);
    }
    Ok(QueryPage { rows, highest: ReadJournalOffset::from_position(highest) })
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
    let revision = slot.revision;
    Ok((slot.into_record(), revision))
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
    let slot = StoredSlot {
      persistence_id: record.persistence_id.clone(),
      revision: expected.value(),
      offset: self.next_offset()?,
      state: SlotState::Stored(record),
    };
    self.store_slot(&slot, sync_parent)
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
    let stored = self.load_slot(pid)?;
    let current = DurableStateRevision::new(stored.revision);
    let expected =
      current.next().ok_or_else(|| DurableStateError::Rejected("durable state revision exhausted".into()))?;
    if let Some(actual) = expected_rev.filter(|rev| !current.accepts(DurableStateRevision::new(*rev))) {
      return Err(DurableStateError::RevisionConflict { expected: expected.value(), actual });
    }
    let state = match stored.tag() {
      | Some(tag) => SlotState::Deleted { tag: tag.to_owned(), timestamp_millis: now_millis() },
      | None => SlotState::NeverStored,
    };
    let slot =
      StoredSlot { persistence_id: pid.to_owned(), revision: expected.value(), offset: self.next_offset()?, state };
    self.store_slot(&slot, sync_parent)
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

fn read_index(root: &Path) -> io::Result<ChangeIndex> {
  let mut index = ChangeIndex::default();
  for entry in fs::read_dir(root)? {
    let path = entry?.path();
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    if name.starts_with("d_") && name.ends_with(".state") {
      let slot = decode_slot(&fs::read(&path)?)?;
      index.recover(slot.offset);
      if let Some(tag) = slot.tag() {
        index.publish(&slot.persistence_id, slot.offset, tag);
      }
    }
  }
  Ok(index)
}

/// The time of a deletion (`PersistenceTestKitDurableStateStore.scala:255`).
fn now_millis() -> u64 {
  let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
  u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn encode_slot(slot: &StoredSlot) -> io::Result<Vec<u8>> {
  let mut body = Vec::new();
  write_str(&mut body, &slot.persistence_id)?;
  body.extend_from_slice(&slot.revision.to_le_bytes());
  body.extend_from_slice(&slot.offset.to_le_bytes());
  match &slot.state {
    | SlotState::NeverStored => body.push(NEVER_STORED),
    | SlotState::Stored(rec) => {
      body.push(STORED);
      write_bytes(&mut body, &rec.payload)?;
      body.extend_from_slice(&rec.serializer_id.to_le_bytes());
      write_str(&mut body, &rec.manifest)?;
      write_str(&mut body, &rec.tag)?;
      body.extend_from_slice(&rec.timestamp_millis.to_le_bytes());
    },
    | SlotState::Deleted { tag, timestamp_millis } => {
      body.push(DELETED);
      write_str(&mut body, tag)?;
      body.extend_from_slice(&timestamp_millis.to_le_bytes());
    },
  }
  encode_frame(STATE_MAGIC, &body)
}

fn decode_slot(bytes: &[u8]) -> io::Result<StoredSlot> {
  let mut c = Cursor::new(decode_single_frame(STATE_MAGIC, bytes)?);
  let (persistence_id, revision, offset) = (c.read_str()?, c.read_u64()?, c.read_u64()?);
  let state = match c.read_u8()? {
    | NEVER_STORED => SlotState::NeverStored,
    | STORED => SlotState::Stored(decode_record(&mut c, &persistence_id, revision)?),
    | DELETED => SlotState::Deleted { tag: c.read_str()?, timestamp_millis: c.read_u64()? },
    | _ => return Err(invalid("invalid durable state presence flag")),
  };
  if !c.is_exhausted() {
    return Err(invalid("trailing bytes in durable state file"));
  }
  Ok(StoredSlot { persistence_id, revision, offset, state })
}

fn decode_record(c: &mut Cursor<'_>, persistence_id: &str, revision: u64) -> io::Result<DurableStateRecord> {
  Ok(DurableStateRecord {
    persistence_id: persistence_id.to_owned(),
    revision,
    payload: c.read_bytes()?,
    serializer_id: c.read_i32()?,
    manifest: c.read_str()?,
    tag: c.read_str()?,
    timestamp_millis: c.read_u64()?,
  })
}

fn io_err(err: io::Error) -> DurableStateError {
  DurableStateError::IoFailure(err.to_string().into_boxed_str())
}
