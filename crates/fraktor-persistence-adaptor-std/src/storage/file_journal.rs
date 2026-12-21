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
  io::{self, ErrorKind, Seek, SeekFrom, Write},
  path::{Path, PathBuf},
  sync::{Arc, Mutex},
};

use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayFailure, ReplayRead, ReplayResult, WriteResult,
};

use crate::{
  driver::{BlockingPortFuture, IoExecutor},
  storage::atomic_io::{
    atomic_write_file, cleanup_temp_files, decode_next_frame, encode_entity_key, encode_frame, invalid, sync_dir,
    write_bytes, write_str, Cursor, RootLock,
  },
};

#[cfg(test)]
#[path = "file_journal_test.rs"]
mod tests;

const JOURNAL_MAGIC: [u8; 4] = *b"FJ01";
const TAG_BATCH: u8 = 1;
const TAG_HIGH_WATER: u8 = 2;

struct OwnedRead {
  pid: String,
  from: u64,
  to: u64,
  raw_offset: u64,
  max: u64,
}

enum JournalFrame {
  Batch(Vec<JournalRecord>),
  HighWater { pid: String, highest: u64 },
}

struct JournalMeta {
  highest: BTreeMap<String, u64>,
  pending_truncate: BTreeMap<String, u64>,
  pending_dir_sync: BTreeSet<String>,
}

struct FileJournalCore {
  root_lock: RootLock,
  meta: Mutex<JournalMeta>,
}

/// Crash-safe file-based [`JournalPort`] storing checksummed append-only per-entity logs.
pub struct FileJournal {
  core: Arc<FileJournalCore>,
  executor: Arc<IoExecutor>,
}

impl FileJournal {
  /// Opens or initializes a file journal rooted at `root`, acquiring exclusive root ownership,
  /// discarding leftover `.tmp` files, and truncating any incomplete crash tail at EOF while
  /// failing closed on mid-log corruption.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if `root` is already open by another handle, cannot be created,
  /// scanned, or repaired, if its worker thread cannot be spawned, or if a log file contains
  /// corrupted frames that are not an incomplete EOF tail.
  pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
    let root_lock = RootLock::acquire(root.as_ref())?;
    let canonical = root_lock.canonical_root();
    cleanup_temp_files(canonical)?;
    let mut highest = BTreeMap::new();
    for entry in fs::read_dir(canonical)? {
      let path = entry?.path();
      if path.is_file()
        && path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("j_") && n.ends_with(".log"))
      {
        recover_log_file(&path, &mut highest)?;
      }
    }
    sync_dir(canonical)?;
    let executor = Arc::new(IoExecutor::try_new("fraktor-file-journal")?);
    Ok(Self {
      core: Arc::new(FileJournalCore {
        root_lock,
        meta: Mutex::new(JournalMeta { highest, pending_truncate: BTreeMap::new(), pending_dir_sync: BTreeSet::new() }),
      }),
      executor,
    })
  }

  /// Returns the canonical root directory backing this journal.
  #[must_use]
  pub fn root_dir(&self) -> &Path {
    self.core.root()
  }
}

impl FileJournalCore {
  fn root(&self) -> &Path {
    self.root_lock.canonical_root()
  }

  fn log_path(&self, pid: &str) -> PathBuf {
    self.root().join(format!("j_{}.log", encode_entity_key(pid)))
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

  fn has_pending_dir_sync(&self, pid: &str) -> bool {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).pending_dir_sync.contains(pid)
  }

  fn record_pending_dir_sync(&self, pid: &str) {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).pending_dir_sync.insert(pid.to_owned());
  }

  fn clear_pending_dir_sync(&self, pid: &str) {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).pending_dir_sync.remove(pid);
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

  fn append_log_frame(&self, pid: &str, frame: &[u8]) -> io::Result<()> {
    self.append_log_frame_with(
      pid,
      frame,
      |file, bytes| {
        file.write_all(bytes)?;
        file.sync_all()
      },
      sync_dir,
    )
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
    if created {
      self.record_pending_dir_sync(pid);
    }
    let mut file = OpenOptions::new().create(true).write(true).truncate(false).open(&path)?;
    if let Some(target_len) = self.pending_truncate(pid) {
      truncate_and_sync(&mut file, target_len)?;
      self.clear_pending_truncate(pid);
    }
    let prev_len = file.seek(SeekFrom::End(0))?;
    let rollback_len = if created && prev_len == 0 { None } else { Some(prev_len) };
    if let Err(err) = persist(&mut file, frame) {
      return Err(self.rollback_failed_append(pid, file, rollback_len, err));
    }
    if self.has_pending_dir_sync(pid) {
      if let Err(err) = sync_parent(self.root()) {
        return Err(self.rollback_failed_append(pid, file, rollback_len, err));
      }
      self.clear_pending_dir_sync(pid);
    }
    drop(file);
    Ok(())
  }

  fn exec_write(&self, batches: Vec<JournalWriteBatch>) -> WriteResult {
    let mut decisions = Vec::with_capacity(batches.len());
    for batch in batches {
      if batch.is_empty() {
        decisions.push(Ok(()));
        continue;
      }
      let pid = batch.persistence_id().to_owned();
      let records = batch.into_records();
      let max_seq = records.iter().map(|r| r.sequence_nr).max().unwrap_or(0);
      let frame = encode_batch_frame(&records).map_err(io_err)?;
      self.append_log_frame(&pid, &frame).map_err(io_err)?;
      let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
      let entry = meta.highest.entry(pid).or_insert(0);
      *entry = (*entry).max(max_seq);
      decisions.push(Ok(()));
    }
    Ok(decisions)
  }

  fn exec_replay(&self, read: &OwnedRead) -> ReplayResult {
    self.exec_replay_with(read, sync_dir)
  }

  fn exec_replay_with(&self, read: &OwnedRead, sync_parent: impl FnOnce(&Path) -> io::Result<()>) -> ReplayResult {
    if read.max == 0 || read.from > read.to {
      return Ok(Vec::new());
    }
    if self.has_pending_dir_sync(&read.pid) {
      sync_parent(self.root()).map_err(|err| ReplayFailure { prefix: Vec::new(), cause: io_err(err) })?;
      self.clear_pending_dir_sync(&read.pid);
    }
    let Some(data) =
      read_optional(&self.log_path(&read.pid)).map_err(|cause| ReplayFailure { prefix: Vec::new(), cause })?
    else {
      return Ok(Vec::new());
    };
    collect_replay_page(&data, read)
  }

  fn exec_delete(&self, pid: &str, to_seq: u64) -> Result<(), JournalError> {
    self.exec_delete_with(pid, to_seq, sync_dir)
  }

  fn exec_delete_with(
    &self,
    pid: &str,
    to_seq: u64,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
  ) -> Result<(), JournalError> {
    let path = self.log_path(pid);
    if let Some(target_len) = self.pending_truncate(pid) {
      let mut file = OpenOptions::new().write(true).open(&path).map_err(io_err)?;
      truncate_and_sync(&mut file, target_len).map_err(io_err)?;
      self.clear_pending_truncate(pid);
    }
    let Some(data) = read_optional(&path)? else {
      if self.has_pending_dir_sync(pid) {
        sync_parent(self.root()).map_err(io_err)?;
        self.clear_pending_dir_sync(pid);
      }
      return Ok(());
    };
    let frames = decode_all_frames(&data)?;
    let highest = self.exec_read_highest(pid);
    let mut rewritten = Vec::new();
    if highest > 0 {
      rewritten.extend_from_slice(&encode_high_water(pid, highest).map_err(io_err)?);
    }
    for frame in frames {
      rewrite_frame(frame, pid, to_seq, &mut rewritten)?;
    }
    self.record_pending_dir_sync(pid);
    atomic_write_file(self.root(), &path, &rewritten, sync_parent).map_err(io_err)?;
    self.clear_pending_dir_sync(pid);
    Ok(())
  }

  fn exec_read_highest(&self, pid: &str) -> u64 {
    self.meta.lock().unwrap_or_else(|e| e.into_inner()).highest.get(pid).copied().unwrap_or(0)
  }
}

impl JournalPort for FileJournal {
  type WriteFuture<'a> = BlockingPortFuture<WriteResult>;
  type ReplayFuture<'a> = BlockingPortFuture<ReplayResult>;
  type DeleteFuture<'a> = BlockingPortFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = BlockingPortFuture<Result<u64, JournalError>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let core = Arc::clone(&self.core);
    BlockingPortFuture::new(Arc::clone(&self.executor), move || core.exec_write(batches))
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    let owned = OwnedRead {
      pid: read.persistence_id.to_owned(),
      from: read.from_sequence_nr,
      to: read.to_sequence_nr,
      raw_offset: read.raw_offset,
      max: read.max,
    };
    let core = Arc::clone(&self.core);
    BlockingPortFuture::new(Arc::clone(&self.executor), move || core.exec_replay(&owned))
  }

  fn delete_messages_to<'a>(&'a mut self, pid: &'a str, to_seq: u64) -> Self::DeleteFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(Arc::clone(&self.executor), move || core.exec_delete(&pid, to_seq))
  }

  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, _from_seq: u64) -> Self::HighestSeqNrFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(Arc::clone(&self.executor), move || Ok(core.exec_read_highest(&pid)))
  }
}

fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, JournalError> {
  match fs::read(path) {
    | Ok(bytes) => Ok(Some(bytes)),
    | Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
    | Err(err) => Err(io_err(err)),
  }
}

fn truncate_and_sync(file: &mut File, len: u64) -> io::Result<()> {
  file.set_len(len)?;
  file.seek(SeekFrom::Start(len))?;
  file.sync_all()
}

fn recover_log_file(path: &Path, highest: &mut BTreeMap<String, u64>) -> io::Result<()> {
  let data = fs::read(path)?;
  let (mut offset, mut truncated) = (0usize, false);
  while offset < data.len() {
    match decode_next_frame(JOURNAL_MAGIC, &data, offset) {
      | Ok(Some((body, next))) => {
        let frame = decode_frame_body(body)?;
        apply_highest(&frame, highest);
        offset = next;
      },
      | Ok(None) => break,
      | Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
        if has_valid_trailing_frame(&data, offset) {
          return Err(invalid("torn or corrupted frame before valid journal suffix"));
        }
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
  Ok(())
}

fn has_valid_trailing_frame(data: &[u8], offset: usize) -> bool {
  let mut pos = offset + 1;
  while pos + JOURNAL_MAGIC.len() <= data.len() {
    if data[pos..pos + JOURNAL_MAGIC.len()] == JOURNAL_MAGIC
      && matches!(
        decode_next_frame(JOURNAL_MAGIC, data, pos),
        Ok(Some((body, _))) if decode_frame_body(body).is_ok()
      )
    {
      return true;
    }
    pos += 1;
  }
  false
}

fn apply_highest(frame: &JournalFrame, highest: &mut BTreeMap<String, u64>) {
  match frame {
    | JournalFrame::Batch(records) => {
      for r in records {
        let e = highest.entry(r.persistence_id.clone()).or_insert(0);
        *e = (*e).max(r.sequence_nr);
      }
    },
    | JournalFrame::HighWater { pid, highest: v } => {
      let e = highest.entry(pid.clone()).or_insert(0);
      *e = (*e).max(*v);
    },
  }
}

fn decode_all_frames(data: &[u8]) -> Result<Vec<JournalFrame>, JournalError> {
  let (mut frames, mut offset) = (Vec::new(), 0usize);
  while let Some((body, next)) = decode_next_frame(JOURNAL_MAGIC, data, offset).map_err(io_err)? {
    offset = next;
    frames.push(decode_frame_body(body).map_err(io_err)?);
  }
  Ok(frames)
}

fn rewrite_frame(frame: JournalFrame, pid: &str, to_seq: u64, out: &mut Vec<u8>) -> Result<(), JournalError> {
  match frame {
    | JournalFrame::Batch(mut records) => {
      for r in records.iter_mut().filter(|r| r.persistence_id == pid && r.sequence_nr <= to_seq) {
        r.deleted = true;
      }
      out.extend_from_slice(&encode_batch_frame(&records).map_err(io_err)?);
    },
    | JournalFrame::HighWater { pid: ref p, highest } if p != pid => {
      out.extend_from_slice(&encode_high_water(p, highest).map_err(io_err)?);
    },
    | JournalFrame::HighWater { .. } => {},
  }
  Ok(())
}

fn collect_replay_page(data: &[u8], read: &OwnedRead) -> ReplayResult {
  let (mut collected, mut skipped, mut offset) = (Vec::new(), 0u64, 0usize);
  while offset < data.len() {
    let Some((body, next)) = decode_next_frame(JOURNAL_MAGIC, data, offset)
      .map_err(|e| ReplayFailure { prefix: collected.clone(), cause: io_err(e) })?
    else {
      break;
    };
    offset = next;
    let frame = decode_frame_body(body).map_err(|e| ReplayFailure { prefix: collected.clone(), cause: io_err(e) })?;
    if let JournalFrame::Batch(records) = frame {
      if push_matching(records, read, &mut skipped, &mut collected) {
        return Ok(collected);
      }
    }
  }
  Ok(collected)
}

fn push_matching(
  records: Vec<JournalRecord>,
  read: &OwnedRead,
  skipped: &mut u64,
  out: &mut Vec<JournalRecord>,
) -> bool {
  for r in records {
    if r.persistence_id != read.pid || r.sequence_nr < read.from || r.sequence_nr > read.to {
      continue;
    }
    if *skipped < read.raw_offset {
      *skipped = skipped.saturating_add(1);
      continue;
    }
    out.push(r);
    if (out.len() as u64) >= read.max {
      return true;
    }
  }
  false
}

fn encode_batch_frame(records: &[JournalRecord]) -> io::Result<Vec<u8>> {
  let mut body = vec![TAG_BATCH];
  let count = u32::try_from(records.len()).map_err(|_| invalid("batch too large"))?;
  body.extend_from_slice(&count.to_le_bytes());
  for r in records {
    write_str(&mut body, &r.persistence_id)?;
    body.extend_from_slice(&r.sequence_nr.to_le_bytes());
    write_bytes(&mut body, &r.payload)?;
    body.extend_from_slice(&r.serializer_id.to_le_bytes());
    write_str(&mut body, &r.manifest)?;
    write_str(&mut body, &r.adapter_manifest)?;
    write_str(&mut body, &r.writer_uuid)?;
    body.extend_from_slice(&r.timestamp_millis.to_le_bytes());
    let tag_count = u32::try_from(r.tags.len()).map_err(|_| invalid("too many tags"))?;
    body.extend_from_slice(&tag_count.to_le_bytes());
    for tag in &r.tags {
      write_str(&mut body, tag)?;
    }
    body.push(u8::from(r.deleted));
  }
  encode_frame(JOURNAL_MAGIC, &body)
}

fn encode_high_water(pid: &str, highest: u64) -> io::Result<Vec<u8>> {
  let mut body = vec![TAG_HIGH_WATER];
  write_str(&mut body, pid)?;
  body.extend_from_slice(&highest.to_le_bytes());
  encode_frame(JOURNAL_MAGIC, &body)
}

fn decode_frame_body(body: &[u8]) -> io::Result<JournalFrame> {
  let mut c = Cursor::new(body);
  let frame = match c.read_u8()? {
    | TAG_BATCH => {
      let count = c.read_u32()? as usize;
      let mut records = Vec::new();
      for _ in 0..count {
        records.push(decode_record(&mut c)?);
      }
      JournalFrame::Batch(records)
    },
    | TAG_HIGH_WATER => JournalFrame::HighWater { pid: c.read_str()?, highest: c.read_u64()? },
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

fn decode_record(c: &mut Cursor<'_>) -> io::Result<JournalRecord> {
  Ok(JournalRecord {
    persistence_id: c.read_str()?,
    sequence_nr: c.read_u64()?,
    payload: c.read_bytes()?,
    serializer_id: c.read_i32()?,
    manifest: c.read_str()?,
    adapter_manifest: c.read_str()?,
    writer_uuid: c.read_str()?,
    timestamp_millis: c.read_u64()?,
    tags: decode_tags(c)?,
    deleted: decode_bool(c)?,
  })
}

fn io_err(err: io::Error) -> JournalError {
  JournalError::IoFailure(err.to_string().into_boxed_str())
}
