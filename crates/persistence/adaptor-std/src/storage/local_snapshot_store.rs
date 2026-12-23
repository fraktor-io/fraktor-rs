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

//! Crash-safe local filesystem snapshot store implementing [`SnapshotStorePort`].

use std::{
  cmp::Reverse,
  fs, io,
  path::{Path, PathBuf},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
};

use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};

use crate::{
  driver::{BlockingPortFuture, IoExecutor},
  storage::atomic_io::{
    atomic_write_file, cleanup_temp_files, decode_single_frame, encode_entity_key, encode_frame, invalid, sync_dir,
    write_bytes, write_str, Cursor, RootLock,
  },
};

#[cfg(test)]
#[path = "local_snapshot_store_test.rs"]
mod tests;

const SNAPSHOT_MAGIC: [u8; 4] = *b"SN01";

/// Snapshots that a load tries, the newest first, before it fails (`max-load-attempts` in Pekko's
/// `reference.conf:290`).
const MAX_LOAD_ATTEMPTS: usize = 3;

struct LocalSnapshotCore {
  root_lock: RootLock,
  pending_dir_sync: AtomicBool,
}

/// Crash-safe file-based [`SnapshotStorePort`] storing one checksummed file per snapshot.
///
/// A load that finds the newest matching snapshot damaged tries the next older ones, up to three
/// snapshots in all, and fails only when none of them can be read (`LocalSnapshotStore.scala:53-127`).
pub struct LocalSnapshotStore {
  core: Arc<LocalSnapshotCore>,
  executor: Arc<IoExecutor>,
}

impl LocalSnapshotStore {
  /// Opens or initializes a local snapshot store rooted at `root`, acquiring exclusive root
  /// ownership and removing leftover `.tmp` files.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if `root` is already open by another handle, cannot be created or
  /// cleaned up, or its worker thread cannot be spawned.
  pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
    let root_lock = RootLock::acquire(root.as_ref())?;
    let canonical = root_lock.canonical_root();
    cleanup_temp_files(canonical)?;
    sync_dir(canonical)?;
    let executor = Arc::new(IoExecutor::try_new("fraktor-local-snapshot-store")?);
    Ok(Self { core: Arc::new(LocalSnapshotCore { root_lock, pending_dir_sync: AtomicBool::new(false) }), executor })
  }

  /// Returns the canonical root directory backing this snapshot store.
  #[must_use]
  pub fn root_dir(&self) -> &Path {
    self.core.root()
  }
}

impl LocalSnapshotCore {
  fn root(&self) -> &Path {
    self.root_lock.canonical_root()
  }

  fn snapshot_path(&self, pid: &str, seq: u64, ts: u64) -> PathBuf {
    self.root().join(format!("s_{}_{seq:020}_{ts:020}.snap", encode_entity_key(pid)))
  }

  fn matching_files(&self, pid: &str) -> Result<Vec<(u64, u64, PathBuf)>, SnapshotError> {
    let prefix = format!("s_{}_", encode_entity_key(pid));
    let mut entries = Vec::new();
    for item in fs::read_dir(self.root()).map_err(io_err)? {
      let path = item.map_err(io_err)?.path();
      if let Some((seq, ts)) =
        path.is_file().then(|| path.file_name().and_then(|n| n.to_str())).flatten().and_then(|n| parse_name(n, &prefix))
      {
        entries.push((seq, ts, path));
      }
    }
    Ok(entries)
  }

  fn exec_load(&self, pid: &str, criteria: SnapshotSelection) -> Result<Option<SnapshotRecord>, SnapshotError> {
    self.exec_load_with(pid, criteria, sync_dir)
  }

  fn exec_load_with(
    &self,
    pid: &str,
    criteria: SnapshotSelection,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<Option<SnapshotRecord>, SnapshotError> {
    if self.has_pending_dir_sync() {
      sync_parent(self.root()).map_err(io_err)?;
      self.pending_dir_sync.store(false, Ordering::Release);
    }
    let mut candidates: Vec<_> =
      self.matching_files(pid)?.into_iter().filter(|(s, t, _)| criteria.matches(*s, *t)).collect();
    candidates.sort_by_key(|entry| Reverse((entry.0, entry.1)));
    let mut failures = 0;
    let mut last_failure = None;
    for (_, _, path) in candidates {
      match fs::read(&path).and_then(|bytes| decode_snapshot(&bytes)) {
        | Ok(record) if record.persistence_id == pid => return Ok(Some(record)),
        | Ok(_) => {},
        // Deleted since the files were listed.
        | Err(error) if error.kind() == io::ErrorKind::NotFound => return self.exec_load(pid, criteria),
        | Err(error) => {
          failures += 1;
          last_failure = Some(error);
        },
      }
      if failures == MAX_LOAD_ATTEMPTS {
        break;
      }
    }
    last_failure.map_or(Ok(None), |error| Err(io_err(error)))
  }

  fn has_pending_dir_sync(&self) -> bool {
    self.pending_dir_sync.load(Ordering::Acquire)
  }

  fn exec_save(&self, snap: SnapshotRecord) -> Result<(), SnapshotError> {
    self.exec_save_with(snap, sync_dir)
  }

  fn exec_save_with(
    &self,
    snap: SnapshotRecord,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), SnapshotError> {
    let path = self.snapshot_path(&snap.persistence_id, snap.sequence_nr, snap.timestamp_millis);
    let bytes = encode_snapshot(&snap).map_err(io_err)?;
    self.pending_dir_sync.store(true, Ordering::Release);
    atomic_write_file(self.root(), &path, &bytes, sync_parent).map_err(io_err)?;
    self.pending_dir_sync.store(false, Ordering::Release);
    Ok(())
  }

  fn delete_matching(&self, pid: &str, pred: impl Fn(u64, u64) -> bool) -> Result<(), SnapshotError> {
    self.delete_matching_with(pid, pred, sync_dir)
  }

  fn delete_matching_with(
    &self,
    pid: &str,
    pred: impl Fn(u64, u64) -> bool,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), SnapshotError> {
    for (seq, ts, path) in self.matching_files(pid)? {
      if pred(seq, ts) && belongs_to_entity(&path, pid)? {
        self.pending_dir_sync.store(true, Ordering::Release);
        fs::remove_file(&path).map_err(io_err)?;
      }
    }
    if self.has_pending_dir_sync() {
      sync_parent(self.root()).map_err(io_err)?;
      self.pending_dir_sync.store(false, Ordering::Release);
    }
    Ok(())
  }
}

impl SnapshotStorePort for LocalSnapshotStore {
  type LoadFuture<'a> = BlockingPortFuture<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = BlockingPortFuture<Result<(), SnapshotError>>;
  type DeleteFuture<'a> = BlockingPortFuture<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = BlockingPortFuture<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, pid: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(Arc::clone(&self.executor), move || core.exec_load(&pid, criteria))
  }

  fn save_snapshot(&mut self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let core = Arc::clone(&self.core);
    BlockingPortFuture::new(Arc::clone(&self.executor), move || core.exec_save(snapshot))
  }

  fn delete_snapshot<'a>(&'a mut self, pid: &'a str, seq: u64, ts: Option<u64>) -> Self::DeleteFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(Arc::clone(&self.executor), move || {
      core.delete_matching(&pid, |s, t| s == seq && ts.is_none_or(|target| t == target))
    })
  }

  fn delete_snapshots<'a>(&'a mut self, pid: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(Arc::clone(&self.executor), move || {
      core.delete_matching(&pid, |s, t| criteria.matches(s, t))
    })
  }
}

fn parse_name(name: &str, prefix: &str) -> Option<(u64, u64)> {
  let (seq, ts) = name.strip_prefix(prefix)?.strip_suffix(".snap")?.split_once('_')?;
  Some((seq.parse().ok()?, ts.parse().ok()?))
}

fn belongs_to_entity(path: &Path, pid: &str) -> Result<bool, SnapshotError> {
  if pid.len() <= 64 {
    return Ok(true);
  }
  Ok(decode_snapshot(&fs::read(path).map_err(io_err)?).map_err(io_err)?.persistence_id == pid)
}

fn encode_snapshot(r: &SnapshotRecord) -> io::Result<Vec<u8>> {
  let mut body = Vec::new();
  write_str(&mut body, &r.persistence_id)?;
  body.extend_from_slice(&r.sequence_nr.to_le_bytes());
  body.extend_from_slice(&r.timestamp_millis.to_le_bytes());
  write_bytes(&mut body, &r.payload)?;
  body.extend_from_slice(&r.serializer_id.to_le_bytes());
  write_str(&mut body, &r.manifest)?;
  encode_frame(SNAPSHOT_MAGIC, &body)
}

fn decode_snapshot(bytes: &[u8]) -> io::Result<SnapshotRecord> {
  let mut c = Cursor::new(decode_single_frame(SNAPSHOT_MAGIC, bytes)?);
  let record = SnapshotRecord {
    persistence_id: c.read_str()?,
    sequence_nr: c.read_u64()?,
    timestamp_millis: c.read_u64()?,
    payload: c.read_bytes()?,
    serializer_id: c.read_i32()?,
    manifest: c.read_str()?,
  };
  if !c.is_exhausted() {
    return Err(invalid("trailing bytes in snapshot"));
  }
  Ok(record)
}

fn io_err(err: io::Error) -> SnapshotError {
  SnapshotError::IoFailure(err.to_string().into_boxed_str())
}
