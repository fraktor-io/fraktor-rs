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

//! Crash-safe append-only file journal implementing [`JournalPort`].

use std::{
  collections::{BTreeMap, BTreeSet},
  fs::{self, File, OpenOptions},
  io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
  mem,
  path::{Path, PathBuf},
  sync::{Arc, Condvar, Mutex},
};

use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, scheduler::TaskExecutor};
use fraktor_persistence_kernel::{
  extension::{PersistenceDispatchers, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};

use crate::{
  driver::{dispatcher_of, BlockingPortFuture},
  storage::{
    atomic_io::{
      atomic_write_file, cleanup_temp_files, decode_next_log_frame, encode_entity_key, encode_log_frame_into, invalid,
      sync_dir, write_bytes, write_str, Cursor, RootLock,
    },
    event_index::EventIndex,
    lent_store::LentStore,
  },
};

#[cfg(test)]
#[path = "file_journal_test.rs"]
mod tests;

/// Version 2 stores the global offset of each event.
const JOURNAL_MAGIC: [u8; 4] = *b"FJ02";
const TAG_BATCH: u8 = 1;
const TAG_HIGH_WATER: u8 = 2;

struct OwnedRead {
  pid: String,
  from: u64,
  to: u64,
  max: u64,
}

/// An event with its position in the order of all events of the journal.
pub(super) struct StoredEvent {
  pub(super) offset: u64,
  pub(super) record: JournalRecord,
}

pub(super) enum JournalFrame {
  Batch(Vec<StoredEvent>),
  /// `offset` is not below any offset that the journal had given out when it wrote the frame.
  HighWater {
    pid: Arc<str>,
    highest: u64,
    offset: u64,
  },
}

#[derive(Clone, Copy, Default)]
struct LogFileState {
  /// Monotonically incremented before and after file rewrites (`delete_messages_to`).
  epoch: u64,
  /// Byte length of the durable, fully synced log prefix. Only advances after a write finishes
  /// persisting and syncing, so concurrent replays never read partial or rolled-back bytes (#2479).
  committed_len: u64,
  /// `true` while `delete_messages_to` is rewriting the log via atomic rename.
  deleting: bool,
}

pub(super) struct JournalMeta {
  highest: BTreeMap<String, u64>,
  pending_truncate: BTreeMap<String, u64>,
  dir_sync_dirty: BTreeMap<String, u64>,
  dir_sync_synced: BTreeMap<String, u64>,
  log_state: BTreeMap<String, LogFileState>,
  /// The persistence IDs whose log a write or a delete is changing.
  changing: BTreeSet<String>,
  pub(super) events: EventIndex,
}

const MAX_SCRATCH_POOL_LEN: usize = 4;
const MAX_RETAINED_SCRATCH_CAPACITY: usize = 256 * 1024;

#[derive(Default)]
struct WriteScratch {
  body: Vec<u8>,
  frame: Vec<u8>,
}

/// The pool lock protects checkout and return only. A caller owns both buffers
/// throughout encoding, file operations and any rollback.
struct WriteScratchGuard<'a> {
  pool: &'a Mutex<Vec<WriteScratch>>,
  scratch: WriteScratch,
}

impl Drop for WriteScratchGuard<'_> {
  fn drop(&mut self) {
    for buf in [&mut self.scratch.body, &mut self.scratch.frame] {
      buf.clear();
      if buf.capacity() > MAX_RETAINED_SCRATCH_CAPACITY {
        *buf = Vec::new();
      }
    }
    let mut pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
    if pool.len() < MAX_SCRATCH_POOL_LEN {
      pool.push(mem::take(&mut self.scratch));
    }
  }
}

pub(crate) struct FileJournalCore {
  scratch_pool: Mutex<Vec<WriteScratch>>,
  root_lock: RootLock,
  pub(super) meta: Mutex<JournalMeta>,
  /// Notified when a persistence ID leaves [`JournalMeta::changing`].
  log_released: Condvar,
}

/// The right to change the log of one persistence ID, until it is dropped.
struct LogTurn<'a> {
  core: &'a FileJournalCore,
  pid: &'a str,
}

impl Drop for LogTurn<'_> {
  fn drop(&mut self) {
    self.core.meta.lock().unwrap_or_else(|e| e.into_inner()).changing.remove(self.pid);
    self.core.log_released.notify_all();
  }
}

/// The offsets of one write. Queries stop below them until it is dropped, whether the write succeeds or not.
struct OffsetReservation<'a> {
  core: &'a FileJournalCore,
  first: u64,
}

impl Drop for OffsetReservation<'_> {
  fn drop(&mut self) {
    self.core.meta.lock().unwrap_or_else(|e| e.into_inner()).events.release(self.first);
  }
}

/// Crash-safe file-based [`JournalPort`] storing checksummed append-only per-entity logs.
///
/// A write or a delete does its file work in the first poll of its future, on the polling thread, and is
/// complete then. The journal actor polls it in its turn, so the actor writes one request after the other
/// on its own thread, and no dispatcher can refuse a write (`LeveldbStore.scala:86-151`, #3062). Replays
/// and reads of the highest sequence number run in parallel on the replay dispatcher so a slow write never
/// blocks reads (`LeveldbRecovery.scala:36-45`, #2479, #3011).
///
/// Callers that share the journal without an actor may overlap their calls. A write or a delete then waits,
/// on its own thread, while another one changes the log of the same persistence ID.
pub struct FileJournal {
  core: Arc<FileJournalCore>,
  replay_dispatcher: Arc<dyn TaskExecutor>,
}

impl FileJournal {
  /// Opens or initializes a file journal rooted at `root`, acquiring exclusive root ownership,
  /// discarding leftover `.tmp` files, and truncating any incomplete crash tail at EOF while
  /// failing closed on mid-log corruption.
  ///
  /// Replays and reads of the highest sequence number run on `replay_dispatcher`. Writes and deletes run on
  /// the thread that polls them.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if `root` is already open by another handle, cannot be created,
  /// scanned, or repaired, or if a log file contains corrupted frames that are not an incomplete EOF tail.
  pub fn open(root: impl AsRef<Path>, replay_dispatcher: Arc<dyn TaskExecutor>) -> io::Result<Self> {
    let root_lock = RootLock::acquire(root.as_ref())?;
    let canonical = root_lock.canonical_root();
    cleanup_temp_files(canonical)?;
    let mut highest = BTreeMap::new();
    let mut log_state = BTreeMap::new();
    let mut events = EventIndex::default();
    for entry in fs::read_dir(canonical)? {
      let path = entry?.path();
      if let Some(stem) = path
        .is_file()
        .then(|| path.file_name().and_then(|n| n.to_str()))
        .flatten()
        .and_then(|n| n.strip_prefix("j_"))
        .and_then(|n| n.strip_suffix(".log"))
      {
        let committed_len = recover_log_file(&path, &mut highest, &mut events)?;
        log_state.insert(stem.to_owned(), LogFileState { epoch: 0, committed_len, deleting: false });
      }
    }
    sync_dir(canonical)?;
    Ok(Self {
      core: Arc::new(FileJournalCore {
        scratch_pool: Mutex::new(Vec::new()),
        root_lock,
        meta: Mutex::new(JournalMeta {
          highest,
          pending_truncate: BTreeMap::new(),
          dir_sync_dirty: BTreeMap::new(),
          dir_sync_synced: BTreeMap::new(),
          log_state,
          changing: BTreeSet::new(),
          events,
        }),
        log_released: Condvar::new(),
      }),
      replay_dispatcher,
    })
  }

  /// Returns the canonical root directory backing this journal.
  #[must_use]
  pub fn root_dir(&self) -> &Path {
    self.core.root()
  }

  /// Builds [`PluginSettings`] that start an [`AsyncWriteJournal`] actor backed by a
  /// [`FileJournal`] rooted at `root` (#2587, #2799).
  ///
  /// The journal is opened once when the plugin is created—returning an [`ExtensionError`] if
  /// `root` cannot be opened or locked—and the opened handle is shared with the plugin actor
  /// across starts and restarts without releasing the root lock or reopening. The actor releases
  /// the lock in its `post_stop`, so `root` can be opened again once its watchers know of its end or
  /// [`when_terminated`](fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem::when_terminated)
  /// has completed. A call that is still running then holds the lock until it ends.
  ///
  /// The actor runs on [`PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID`], or on the
  /// dispatcher that [`PluginSettings::with_dispatcher`] names, and writes inside its turns. The replays run on
  /// [`PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID`], as the file journal of Pekko has it
  /// (`reference.conf:299-301`). The [`PersistenceSetup`](fraktor_persistence_kernel::extension::PersistenceSetup)
  /// that holds the plugin defines both.
  #[must_use]
  pub fn plugin_settings(root: impl Into<PathBuf>) -> PluginSettings {
    Self::plugin_settings_with(root, PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID)
  }

  /// Builds the settings that [`plugin_settings`](Self::plugin_settings) does, with the replays on the
  /// dispatcher called `replay_dispatcher`, as the `replay-dispatcher` of a plugin's configuration names it
  /// (`LeveldbRecovery.scala:33-34`).
  #[must_use]
  pub fn plugin_settings_with(root: impl Into<PathBuf>, replay_dispatcher: &str) -> PluginSettings {
    let root = root.into();
    let replay_dispatcher = replay_dispatcher.to_owned();
    PluginSettings::new_with_system(move |system, _, _| {
      let replay_dispatcher = dispatcher_of(system, &replay_dispatcher)?;
      let journal =
        Self::open(&root, replay_dispatcher).map_err(|err| ExtensionError::new("IoError", err.to_string()))?;
      let Self { core, replay_dispatcher } = journal;
      let store = LentStore::new(core);
      Ok(AsyncWriteJournal::props_with_storage(
        move || store.lend(),
        move |_, core| Ok(Self { core: core?, replay_dispatcher: Arc::clone(&replay_dispatcher) }),
      ))
    })
    .with_dispatcher(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID)
  }

  /// The storage and the replay dispatcher for a reader that takes no root lock.
  pub(crate) fn read_side(&self) -> (Arc<FileJournalCore>, Arc<dyn TaskExecutor>) {
    (Arc::clone(&self.core), Arc::clone(&self.replay_dispatcher))
  }
}

impl FileJournalCore {
  fn take_write_scratch(&self) -> WriteScratchGuard<'_> {
    let scratch = self.scratch_pool.lock().unwrap_or_else(|e| e.into_inner()).pop().unwrap_or_default();
    WriteScratchGuard { pool: &self.scratch_pool, scratch }
  }

  fn root(&self) -> &Path {
    self.root_lock.canonical_root()
  }

  fn log_path(&self, pid: &str) -> PathBuf {
    self.root().join(format!("j_{}.log", encode_entity_key(pid)))
  }

  /// Waits until no write or delete changes the log of `pid`, and then keeps the others out.
  fn log_turn<'a>(&'a self, pid: &'a str) -> LogTurn<'a> {
    let meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
    let mut meta =
      self.log_released.wait_while(meta, |meta| meta.changing.contains(pid)).unwrap_or_else(|e| e.into_inner());
    meta.changing.insert(pid.to_owned());
    LogTurn { core: self, pid }
  }

  fn reserve_offsets(&self, count: usize) -> io::Result<OffsetReservation<'_>> {
    let first = self.meta.lock().unwrap_or_else(|e| e.into_inner()).events.reserve(count)?;
    Ok(OffsetReservation { core: self, first })
  }

  fn pending_truncate(&self, pid: &str) -> Option<u64> {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).pending_truncate.get(pid).copied()
  }

  fn clear_pending_truncate(&self, pid: &str) {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).pending_truncate.remove(pid);
  }

  fn record_pending_truncate(&self, pid: &str, len: u64) {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).pending_truncate.entry(pid.to_owned()).or_insert(len);
  }

  fn pending_dir_sync_gen(&self, pid: &str) -> Option<u64> {
    let meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
    let dirty = meta.dir_sync_dirty.get(pid).copied().unwrap_or(0);
    let synced = meta.dir_sync_synced.get(pid).copied().unwrap_or(0);
    (synced < dirty).then_some(dirty)
  }

  fn mark_dir_sync_dirty(&self, pid: &str) -> u64 {
    let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
    let entry = meta.dir_sync_dirty.entry(pid.to_owned()).or_insert(0);
    *entry = entry.saturating_add(1);
    *entry
  }

  fn advance_dir_sync(&self, pid: &str, generation: u64) {
    let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
    let entry = meta.dir_sync_synced.entry(pid.to_owned()).or_insert(0);
    *entry = (*entry).max(generation);
  }

  fn rollback_failed_append(&self, pid: &str, mut file: File, prev_len: Option<u64>, err: io::Error) -> io::Error {
    let target_len = prev_len.unwrap_or(0);
    let truncate_res = truncate_and_sync(&mut file, target_len);
    drop(file);
    if prev_len.is_none() && fs::remove_file(self.log_path(pid)).is_ok() {
      self.clear_pending_truncate(pid);
      return err;
    }
    match truncate_res {
      | Ok(()) => {
        self.clear_pending_truncate(pid);
        err
      },
      | Err(rb_err) => {
        self.record_pending_truncate(pid, target_len);
        io::Error::new(err.kind(), format!("{err}; rollback to {target_len} bytes also failed: {rb_err}"))
      },
    }
  }

  fn append_log_frame_with(
    &self,
    pid: &str,
    frame: &[u8],
    persist: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> io::Result<()> {
    let path = self.log_path(pid);
    let created = !path.exists();
    let mut file = OpenOptions::new().create(true).write(true).truncate(false).open(&path)?;
    if let Some(target_len) = self.pending_truncate(pid) {
      truncate_and_sync(&mut file, target_len)?;
      self.clear_pending_truncate(pid);
    }
    let prev_len = file.seek(SeekFrom::End(0))?;
    let rollback_len = if created && prev_len == 0 { None } else { Some(prev_len) };
    if let Err(err) = persist(&mut file, frame) {
      if created {
        self.mark_dir_sync_dirty(pid);
      }
      return Err(self.rollback_failed_append(pid, file, rollback_len, err));
    }
    let sync_gen = if created { Some(self.mark_dir_sync_dirty(pid)) } else { self.pending_dir_sync_gen(pid) };
    if let Some(generation) = sync_gen {
      if let Err(err) = sync_parent(self.root()) {
        return Err(self.rollback_failed_append(pid, file, rollback_len, err));
      }
      self.advance_dir_sync(pid, generation);
    }
    let committed_len = prev_len.saturating_add(frame.len() as u64);
    drop(file);
    let key = encode_entity_key(pid);
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).log_state.entry(key).or_default().committed_len = committed_len;
    Ok(())
  }

  fn exec_write(&self, batches: Vec<JournalWriteBatch>) -> WriteResult {
    self.exec_write_with(batches, write_and_sync)
  }

  fn exec_write_with(
    &self,
    batches: Vec<JournalWriteBatch>,
    persist: impl Fn(&mut File, &[u8]) -> io::Result<()>,
  ) -> WriteResult {
    let mut guard = self.take_write_scratch();
    let scratch = &mut guard.scratch;
    let mut decisions = Vec::with_capacity(batches.len());
    for batch in batches {
      if batch.is_empty() {
        decisions.push(Ok(()));
        continue;
      }
      let pid = batch.persistence_id().to_owned();
      let records = batch.into_records();
      let max_seq = records.iter().map(|r| r.sequence_nr).max().unwrap_or(0);
      let _turn = self.log_turn(&pid);
      let offsets = self.reserve_offsets(records.len()).map_err(io_err)?;
      scratch.frame.clear();
      scratch.append_batch(records.len(), (offsets.first..).zip(&records)).map_err(io_err)?;
      self.append_log_frame_with(&pid, &scratch.frame, &persist, sync_dir).map_err(io_err)?;
      let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
      let entry = meta.highest.entry(pid.clone()).or_insert(0);
      *entry = (*entry).max(max_seq);
      for (offset, record) in (offsets.first..).zip(&records) {
        meta.events.record_event(&record.persistence_id, offset, query_tags(record));
      }
      drop(meta);
      decisions.push(Ok(()));
    }
    Ok(decisions)
  }

  fn exec_replay(&self, read: &OwnedRead, recovery_callback: RecoveryCallback) -> Result<(), JournalError> {
    self.exec_replay_with(read, recovery_callback, sync_dir)
  }

  fn exec_replay_with(
    &self,
    read: &OwnedRead,
    recovery_callback: RecoveryCallback,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), JournalError> {
    if read.max == 0 || read.from > read.to {
      return Ok(());
    }
    self.sync_pending_dir(&read.pid, sync_parent)?;
    match self.read_committed_log(&read.pid)? {
      | Some(data) => replay_events(&data, read, recovery_callback),
      | None => Ok(()),
    }
  }

  /// Completes the directory sync that a failed change of `pid` has left, before a reader sees its log.
  pub(super) fn sync_pending_dir(
    &self,
    pid: &str,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), JournalError> {
    if let Some(generation) = self.pending_dir_sync_gen(pid) {
      sync_parent(self.root()).map_err(io_err)?;
      self.advance_dir_sync(pid, generation);
    }
    Ok(())
  }

  fn log_file_state(&self, key: &str) -> LogFileState {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).log_state.get(key).copied().unwrap_or_default()
  }

  /// Reads a durable, complete snapshot of `pid`'s log without observing in-flight appends or
  /// torn writes during concurrent deletes (#2479).
  pub(super) fn read_committed_log(&self, pid: &str) -> Result<Option<Vec<u8>>, JournalError> {
    let key = encode_entity_key(pid);
    let path = self.log_path(pid);
    loop {
      let before = self.log_file_state(&key);
      let data = if before.deleting {
        read_optional(&path)?
      } else if before.committed_len == 0 {
        None
      } else {
        read_prefix(&path, before.committed_len)?
      };
      let after = self.log_file_state(&key);
      if after.epoch != before.epoch || after.deleting != before.deleting {
        continue;
      }
      if !before.deleting {
        let actual_len = data.as_ref().map_or(0, |bytes| bytes.len() as u64);
        if actual_len != before.committed_len {
          return Err(JournalError::IoFailure(
            format!("journal log shorter than committed length ({actual_len} < {})", before.committed_len)
              .into_boxed_str(),
          ));
        }
      }
      return Ok(data);
    }
  }

  fn exec_delete(&self, pid: &str, to_seq: u64) -> Result<(), JournalError> {
    let _turn = self.log_turn(pid);
    self.exec_delete_with(pid, to_seq, sync_dir)
  }

  fn exec_delete_with(
    &self,
    pid: &str,
    to_seq: u64,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), JournalError> {
    let path = self.log_path(pid);
    let key = encode_entity_key(pid);
    if let Some(target_len) = self.pending_truncate(pid) {
      let mut file = OpenOptions::new().write(true).open(&path).map_err(io_err)?;
      truncate_and_sync(&mut file, target_len).map_err(io_err)?;
      self.clear_pending_truncate(pid);
    }
    let Some(data) = read_optional(&path)? else {
      return self.sync_pending_dir(pid, sync_parent);
    };
    let frames = decode_all_frames(&data)?;
    let highest = self.exec_read_highest(pid);
    let mut guard = self.take_write_scratch();
    let rewritten = &mut guard.scratch;
    if highest > 0 {
      let offset = self.meta.lock().unwrap_or_else(|e| e.into_inner()).events.last();
      rewritten.append_high_water(pid, highest, offset).map_err(io_err)?;
    }
    let mut removed = Vec::new();
    for frame in frames {
      rewrite_frame(frame, pid, to_seq, rewritten, &mut removed)?;
    }
    {
      let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
      let entry = meta.log_state.entry(key.clone()).or_default();
      entry.deleting = true;
      entry.epoch = entry.epoch.wrapping_add(1);
    }
    let mut renamed = false;
    let write_res = atomic_write_file(self.root(), &path, &rewritten.frame, |dir| {
      renamed = true;
      let generation = self.mark_dir_sync_dirty(pid);
      sync_parent(dir)?;
      self.advance_dir_sync(pid, generation);
      Ok(())
    })
    .map_err(io_err);
    {
      let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
      let entry = meta.log_state.entry(key).or_default();
      if renamed {
        entry.committed_len = rewritten.frame.len() as u64;
      }
      entry.deleting = false;
      entry.epoch = entry.epoch.wrapping_add(1);
      for event in removed.iter().filter(|_| renamed) {
        meta.events.forget_event(event.offset, &event.record.tags);
      }
    }
    write_res?;
    Ok(())
  }

  pub(super) fn exec_read_highest(&self, pid: &str) -> u64 {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).highest.get(pid).copied().unwrap_or(0)
  }
}

impl JournalPort for FileJournal {
  type DeleteFuture<'a> = BlockingPortFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = BlockingPortFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = BlockingPortFuture<Result<(), JournalError>>;
  type WriteFuture<'a> = BlockingPortFuture<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let core = Arc::clone(&self.core);
    BlockingPortFuture::in_place(
      move || core.exec_write(batches),
      |msg| Err(JournalError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let read = OwnedRead { pid: persistence_id.to_owned(), from: from_sequence_nr, to: to_sequence_nr, max };
    let core = Arc::clone(&self.core);
    BlockingPortFuture::new(
      Arc::clone(&self.replay_dispatcher),
      move || core.exec_replay(&read, recovery_callback),
      |msg| Err(JournalError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn delete_messages_to<'a>(&'a self, pid: &'a str, to_seq: u64) -> Self::DeleteFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::in_place(
      move || core.exec_delete(&pid, to_seq),
      |msg| Err(JournalError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, _from_seq: u64) -> Self::HighestSeqNrFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(
      Arc::clone(&self.replay_dispatcher),
      move || Ok(core.exec_read_highest(&pid)),
      |msg| Err(JournalError::IoFailure(msg.into_boxed_str())),
    )
  }
}

fn read_prefix(path: &Path, len: u64) -> Result<Option<Vec<u8>>, JournalError> {
  let file = match File::open(path) {
    | Ok(file) => file,
    | Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
    | Err(err) => return Err(io_err(err)),
  };
  let mut bytes = Vec::with_capacity(usize::try_from(len).unwrap_or(0));
  file.take(len).read_to_end(&mut bytes).map_err(io_err)?;
  Ok(Some(bytes))
}

fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, JournalError> {
  match fs::read(path) {
    | Ok(bytes) => Ok(Some(bytes)),
    | Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
    | Err(err) => Err(io_err(err)),
  }
}

fn write_and_sync(file: &mut File, bytes: &[u8]) -> io::Result<()> {
  file.write_all(bytes)?;
  file.sync_all()
}

fn truncate_and_sync(file: &mut File, len: u64) -> io::Result<()> {
  file.set_len(len)?;
  file.seek(SeekFrom::Start(len))?;
  file.sync_all()
}

fn recover_log_file(path: &Path, highest: &mut BTreeMap<String, u64>, events: &mut EventIndex) -> io::Result<u64> {
  let data = fs::read(path)?;
  let (mut offset, mut truncated) = (0usize, false);
  while offset < data.len() {
    match decode_next_log_frame(JOURNAL_MAGIC, &data, offset) {
      | Ok(Some((body, next))) => {
        let frame = decode_frame_body(&body)?;
        apply_highest(&frame, highest);
        index_frame(&frame, events);
        offset = next;
      },
      | Ok(None) => break,
      | Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
        truncated = true;
        break;
      },
      | Err(err) => return Err(err),
    }
  }
  if truncated {
    let mut file = OpenOptions::new().write(true).open(path)?;
    truncate_and_sync(&mut file, offset as u64)?;
  }
  Ok(offset as u64)
}

fn apply_highest(frame: &JournalFrame, highest: &mut BTreeMap<String, u64>) {
  match frame {
    | JournalFrame::Batch(events) => {
      for StoredEvent { record: r, .. } in events {
        if let Some(seq) = highest.get_mut(r.persistence_id.as_ref()) {
          *seq = (*seq).max(r.sequence_nr);
        } else {
          highest.insert(r.persistence_id.to_string(), r.sequence_nr);
        }
      }
    },
    | JournalFrame::HighWater { pid, highest: v, .. } => {
      let e = highest.entry(pid.to_string()).or_insert(0);
      *e = (*e).max(*v);
    },
  }
}

fn index_frame(frame: &JournalFrame, index: &mut EventIndex) {
  match frame {
    | JournalFrame::Batch(events) => {
      for StoredEvent { offset, record } in events {
        index.record_event(&record.persistence_id, *offset, query_tags(record));
      }
    },
    | JournalFrame::HighWater { pid, offset, .. } => index.record_name(pid, *offset),
  }
}

/// A deleted event answers no query.
fn query_tags(record: &JournalRecord) -> &[String] {
  if record.deleted {
    &[]
  } else {
    &record.tags
  }
}

pub(super) fn decode_all_frames(data: &[u8]) -> Result<Vec<JournalFrame>, JournalError> {
  let (mut frames, mut offset) = (Vec::new(), 0usize);
  while let Some((body, next)) = decode_next_log_frame(JOURNAL_MAGIC, data, offset).map_err(io_err)? {
    offset = next;
    frames.push(decode_frame_body(&body).map_err(io_err)?);
  }
  Ok(frames)
}

fn rewrite_frame(
  frame: JournalFrame,
  pid: &str,
  to_seq: u64,
  out: &mut WriteScratch,
  removed: &mut Vec<StoredEvent>,
) -> Result<(), JournalError> {
  match frame {
    | JournalFrame::Batch(events) => {
      let (deleted, kept): (Vec<_>, Vec<_>) = events
        .into_iter()
        .partition(|event| event.record.persistence_id.as_ref() == pid && event.record.sequence_nr <= to_seq);
      removed.extend(deleted);
      if !kept.is_empty() {
        out.append_batch(kept.len(), kept.iter().map(|event| (event.offset, &event.record))).map_err(io_err)?;
      }
    },
    | JournalFrame::HighWater { pid: ref p, highest, offset } if p.as_ref() != pid => {
      out.append_high_water(p, highest, offset).map_err(io_err)?;
    },
    | JournalFrame::HighWater { .. } => {},
  }
  Ok(())
}

fn replay_events(data: &[u8], read: &OwnedRead, mut recovery_callback: RecoveryCallback) -> Result<(), JournalError> {
  let (mut left, mut offset) = (read.max, 0usize);
  while let Some((body, next)) = decode_next_log_frame(JOURNAL_MAGIC, data, offset).map_err(io_err)? {
    offset = next;
    let JournalFrame::Batch(events) = decode_frame_body(&body).map_err(io_err)? else {
      continue;
    };
    for StoredEvent { record: event, .. } in events {
      if event.deleted
        || event.persistence_id.as_ref() != read.pid
        || !(read.from..=read.to).contains(&event.sequence_nr)
      {
        continue;
      }
      recovery_callback(event)?;
      left -= 1;
      if left == 0 {
        return Ok(());
      }
    }
  }
  Ok(())
}

impl WriteScratch {
  fn append_batch<'r>(
    &mut self,
    count: usize,
    events: impl Iterator<Item = (u64, &'r JournalRecord)>,
  ) -> io::Result<()> {
    let body = &mut self.body;
    body.clear();
    body.push(TAG_BATCH);
    let count = u32::try_from(count).map_err(|_| invalid("batch too large"))?;
    body.extend_from_slice(&count.to_le_bytes());
    for (offset, r) in events {
      body.extend_from_slice(&offset.to_le_bytes());
      write_str(body, &r.persistence_id)?;
      body.extend_from_slice(&r.sequence_nr.to_le_bytes());
      write_bytes(body, &r.payload)?;
      body.extend_from_slice(&r.serializer_id.to_le_bytes());
      write_str(body, &r.manifest)?;
      write_str(body, &r.adapter_manifest)?;
      write_str(body, &r.writer_uuid)?;
      body.extend_from_slice(&r.timestamp_millis.to_le_bytes());
      let tag_count = u32::try_from(r.tags.len()).map_err(|_| invalid("too many tags"))?;
      body.extend_from_slice(&tag_count.to_le_bytes());
      for tag in &r.tags {
        write_str(body, tag)?;
      }
      body.push(u8::from(r.deleted));
    }
    encode_log_frame_into(JOURNAL_MAGIC, body, &mut self.frame)
  }

  fn append_high_water(&mut self, pid: &str, highest: u64, offset: u64) -> io::Result<()> {
    self.body.clear();
    self.body.push(TAG_HIGH_WATER);
    write_str(&mut self.body, pid)?;
    self.body.extend_from_slice(&highest.to_le_bytes());
    self.body.extend_from_slice(&offset.to_le_bytes());
    encode_log_frame_into(JOURNAL_MAGIC, &self.body, &mut self.frame)
  }
}

fn decode_frame_body(body: &[u8]) -> io::Result<JournalFrame> {
  let mut c = Cursor::new(body);
  let frame = match c.read_u8()? {
    | TAG_BATCH => {
      let count = c.read_u32()? as usize;
      let mut events = Vec::new();
      for _ in 0..count {
        events.push(StoredEvent { offset: c.read_u64()?, record: decode_record(&mut c)? });
      }
      JournalFrame::Batch(events)
    },
    | TAG_HIGH_WATER => {
      JournalFrame::HighWater { pid: decode_shared_str(&mut c)?, highest: c.read_u64()?, offset: c.read_u64()? }
    },
    | _ => return Err(invalid("unknown journal frame tag")),
  };
  if !c.is_exhausted() {
    return Err(invalid("trailing bytes in journal frame"));
  }
  Ok(frame)
}

fn decode_tags(c: &mut Cursor<'_>) -> io::Result<Vec<String>> {
  let mut tags = Vec::new();
  for _ in 0..c.read_u32()? {
    tags.push(c.read_str()?);
  }
  Ok(tags)
}

fn decode_bool(c: &mut Cursor<'_>) -> io::Result<bool> {
  match c.read_u8()? {
    | 0 => Ok(false),
    | 1 => Ok(true),
    | _ => Err(invalid("invalid deleted flag")),
  }
}

fn decode_shared_str(c: &mut Cursor<'_>) -> io::Result<Arc<str>> {
  Ok(match c.read_str_slice()? {
    | "" => Arc::default(),
    | text => Arc::from(text),
  })
}

fn decode_record(c: &mut Cursor<'_>) -> io::Result<JournalRecord> {
  Ok(JournalRecord {
    persistence_id: decode_shared_str(c)?,
    sequence_nr: c.read_u64()?,
    payload: c.read_bytes()?,
    serializer_id: c.read_i32()?,
    manifest: decode_shared_str(c)?,
    adapter_manifest: decode_shared_str(c)?,
    writer_uuid: decode_shared_str(c)?,
    timestamp_millis: c.read_u64()?,
    tags: decode_tags(c)?,
    deleted: decode_bool(c)?,
  })
}

fn io_err(err: io::Error) -> JournalError {
  JournalError::IoFailure(err.to_string().into_boxed_str())
}
