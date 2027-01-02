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
  fs,
  io::{self, Write},
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  path::{Path, PathBuf},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    extension::ExtensionError,
    logging::{empty_mdc, ActorLogClass, Error},
    scheduler::TaskExecutor,
    supervision::{ActorError, FailureCause},
  },
  ignore_unwind,
  serialization::{Serialization, SerializationExtension, SerializerId},
  UserValue,
};
use fraktor_persistence_kernel::{
  extension::{PersistenceDispatchers, PluginSettings},
  snapshot::SnapshotStore,
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};

use crate::{
  driver::{dispatcher_of, BlockingPortFuture},
  storage::{
    atomic_io::{
      atomic_write_file, cleanup_temp_files, decode_single_frame, encode_entity_key, encode_frame, invalid, sync_dir,
      write_bytes, write_str, Cursor, RootLock,
    },
    lent_store::LentStore,
    snapshot_load_failure::SnapshotLoadFailure,
  },
};

#[cfg(test)]
#[path = "local_snapshot_store_test.rs"]
mod tests;

const SNAPSHOT_MAGIC: [u8; 4] = *b"SN01";
/// The numeric class of the events that an actor logs.
const ACTOR_LOG_CLASS: i32 = 3;

/// Receives each snapshot that a load could not read.
type LoadFailureReceiver = Box<dyn Fn(&SnapshotLoadFailure<'_>) + Send + Sync>;

/// Refuses a snapshot whose state cannot be read.
type StateCheck = Box<dyn Fn(&SnapshotRecord) -> io::Result<()> + Send + Sync>;

struct LocalSnapshotCore {
  root_lock: RootLock,
  dirty_dir_sync: AtomicU64,
  synced_dir_sync: AtomicU64,
  max_load_attempts: NonZeroUsize,
  on_load_failure: UserValue<LoadFailureReceiver>,
  check_state: UserValue<StateCheck>,
}

/// Crash-safe file-based [`SnapshotStorePort`] storing one checksummed file per snapshot.
///
/// Each load, save, and delete runs as a task of its own on the dispatcher that the store was
/// opened with, so calls overlap (`LocalSnapshotStore.scala:47,53-100`, #2479, #3011).
/// A load that cannot read the newest matching snapshot tries the next older ones, up to the maximum
/// number of attempts, and fails only when none of them can be read. It reports every snapshot that it
/// could not read (`LocalSnapshotStore.scala:53-127`).
pub struct LocalSnapshotStore {
  core: Arc<LocalSnapshotCore>,
  stream_dispatcher: Arc<dyn TaskExecutor>,
}

impl LocalSnapshotStore {
  /// Attempts of a load in a store from [`Self::open`] (`max-load-attempts` in Pekko's
  /// `reference.conf:290`).
  pub const DEFAULT_MAX_LOAD_ATTEMPTS: NonZeroUsize = NonZeroUsize::new(3).expect("not zero");

  /// Opens or initializes a local snapshot store rooted at `root`, acquiring exclusive root
  /// ownership and removing leftover `.tmp` files. Every later call does its file work on
  /// `stream_dispatcher`, as Pekko's `stream-dispatcher` does (`LocalSnapshotStore.scala:47`).
  ///
  /// A load tries [`Self::DEFAULT_MAX_LOAD_ATTEMPTS`] snapshots, and writes each one that it cannot
  /// read to standard error. Use [`Self::open_with`] to change either.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if `root` is already open by another handle, cannot be created or
  /// cleaned up.
  pub fn open(root: impl AsRef<Path>, stream_dispatcher: Arc<dyn TaskExecutor>) -> io::Result<Self> {
    Self::open_with(root, stream_dispatcher, Self::DEFAULT_MAX_LOAD_ATTEMPTS, write_to_standard_error)
  }

  /// Opens a store as [`Self::open`] does. A load tries at most `max_load_attempts` snapshots, and
  /// passes each one that it cannot read to `on_load_failure`.
  ///
  /// `on_load_failure` runs on the thread that does the store's file work, so it must not wait for
  /// this store. If `on_load_failure` panics, the panic is caught on that thread, the
  /// in-flight load completes with [`SnapshotError::IoFailure`], and subsequent calls on the store
  /// continue to be served.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] of kind [`io::ErrorKind::InvalidInput`] if `max_load_attempts` is less
  /// than 2, as Pekko's store refuses to start (`LocalSnapshotStore.scala:45`). Otherwise returns an
  /// [`io::Error`] in the same cases as [`Self::open`].
  pub fn open_with(
    root: impl AsRef<Path>,
    stream_dispatcher: Arc<dyn TaskExecutor>,
    max_load_attempts: NonZeroUsize,
    on_load_failure: impl Fn(&SnapshotLoadFailure<'_>) + Send + Sync + 'static,
  ) -> io::Result<Self> {
    Self::open_checking(root, stream_dispatcher, max_load_attempts, on_load_failure, |_| Ok(()))
  }

  /// Opens a store as [`Self::open_with`] does. A snapshot that `check_state` refuses counts as one that the
  /// load cannot read.
  fn open_checking(
    root: impl AsRef<Path>,
    stream_dispatcher: Arc<dyn TaskExecutor>,
    max_load_attempts: NonZeroUsize,
    on_load_failure: impl Fn(&SnapshotLoadFailure<'_>) + Send + Sync + 'static,
    check_state: impl Fn(&SnapshotRecord) -> io::Result<()> + Send + Sync + 'static,
  ) -> io::Result<Self> {
    // They come before the checks, whose refusal drops both.
    let on_load_failure: UserValue<LoadFailureReceiver> = UserValue::new(Box::new(on_load_failure));
    let check_state: UserValue<StateCheck> = UserValue::new(Box::new(check_state));
    if max_load_attempts.get() < 2 {
      return Err(io::Error::new(io::ErrorKind::InvalidInput, "max_load_attempts must be at least 2"));
    }
    let root_lock = RootLock::acquire(root.as_ref())?;
    let canonical = root_lock.canonical_root();
    cleanup_temp_files(canonical)?;
    sync_dir(canonical)?;
    let core = LocalSnapshotCore {
      root_lock,
      dirty_dir_sync: AtomicU64::new(0),
      synced_dir_sync: AtomicU64::new(0),
      max_load_attempts,
      on_load_failure,
      check_state,
    };
    Ok(Self { core: Arc::new(core), stream_dispatcher })
  }

  /// Returns the canonical root directory backing this snapshot store.
  #[must_use]
  pub fn root_dir(&self) -> &Path {
    self.core.root()
  }

  /// Builds [`PluginSettings`] that start a [`SnapshotStore`] actor backed by a
  /// [`LocalSnapshotStore`] rooted at `root` (#2587, #2799).
  ///
  /// The store is opened once when the plugin is created—returning an [`ExtensionError`] if
  /// `root` cannot be opened or locked—and the opened handle is shared with the plugin actor
  /// across starts and restarts without releasing the root lock or reopening. The actor releases
  /// the lock in its `post_stop`, so `root` can be opened again once its watchers know of its end or
  /// [`when_terminated`](fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem::when_terminated)
  /// has completed. A call that is still running then holds the lock until it ends.
  ///
  /// The actor runs on [`PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID`] and the file work on
  /// [`PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID`] (`reference.conf:280-282`). The
  /// [`PersistenceSetup`](fraktor_persistence_kernel::extension::PersistenceSetup) that holds the plugin
  /// defines both.
  ///
  /// A load also passes over a snapshot whose state the serializers of the actor system cannot read, within
  /// the same attempts. Each snapshot that a load cannot read is an error in the log of the actor system
  /// (`LocalSnapshotStore.scala:111-127`).
  #[must_use]
  pub fn plugin_settings(root: impl Into<PathBuf>) -> PluginSettings {
    Self::plugin_settings_with(root, PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID)
  }

  /// Builds the settings that [`plugin_settings`](Self::plugin_settings) does, with the file work on the
  /// dispatcher called `stream_dispatcher`, as the `stream-dispatcher` of a plugin's configuration names it
  /// (`LocalSnapshotStore.scala:47`).
  #[must_use]
  pub fn plugin_settings_with(root: impl Into<PathBuf>, stream_dispatcher: &str) -> PluginSettings {
    let root = root.into();
    let stream_dispatcher = stream_dispatcher.to_owned();
    PluginSettings::new_with_system(move |system, _, config_path| {
      let stream_dispatcher = dispatcher_of(system, &stream_dispatcher)?;
      let on_load_failure = write_to_log(system, config_path);
      let serialization = system.extension(&SerializationExtension)?;
      let attempts = Self::DEFAULT_MAX_LOAD_ATTEMPTS;
      let store = Self::open_checking(&root, stream_dispatcher, attempts, on_load_failure, move |record| {
        deserialize(&serialization, record)
      })
      .map_err(|err| ExtensionError::new("IoError", err.to_string()))?;
      let Self { core, stream_dispatcher } = store;
      let store = LentStore::new(core);
      Ok(SnapshotStore::props_with_storage(
        move || store.lend(),
        move |_, core| Ok(Self { core: core?, stream_dispatcher: Arc::clone(&stream_dispatcher) }),
      ))
    })
    .with_dispatcher(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID)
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
      let dirty = self.dirty_dir_sync.load(Ordering::Acquire);
      sync_parent(self.root()).map_err(io_err)?;
      self.synced_dir_sync.fetch_max(dirty, Ordering::Release);
    }
    loop {
      match self.load_newest_readable(pid, criteria)? {
        // The oldest snapshot tried was deleted after the files were listed, so list them again.
        | Err(error) if error.kind() == io::ErrorKind::NotFound => {},
        | loaded => return loaded.map_err(io_err),
      }
    }
  }

  /// Tries the newest matching snapshots, and returns the last failure when none can be read.
  fn load_newest_readable(
    &self,
    pid: &str,
    criteria: SnapshotSelection,
  ) -> Result<io::Result<Option<SnapshotRecord>>, SnapshotError> {
    let mut candidates: Vec<_> =
      self.matching_files(pid)?.into_iter().filter(|(s, t, _)| criteria.matches(*s, *t)).collect();
    candidates.sort_by_key(|entry| Reverse((entry.0, entry.1)));
    let mut attempts_left = self.max_load_attempts.get();
    let mut last_failure = None;
    let mut candidates = candidates.into_iter();
    while let Some((sequence_nr, timestamp_millis, path)) = candidates.next().filter(|_| attempts_left > 0) {
      match self.read_snapshot(&path, pid) {
        | Ok(Some(record)) => return Ok(Ok(Some(record))),
        // Another entity whose long identifier has the same file name.
        | Ok(None) => {},
        | Err(error) => {
          attempts_left -= 1;
          (self.on_load_failure)(&SnapshotLoadFailure {
            persistence_id: pid,
            sequence_nr,
            timestamp_millis,
            error: &error,
            remaining_attempts: attempts_left.min(candidates.len()),
          });
          last_failure = Some(error);
        },
      }
    }
    Ok(last_failure.map_or(Ok(None), Err))
  }

  /// Reads the snapshot at `path`, or returns `None` when it is not one of `pid`.
  fn read_snapshot(&self, path: &Path, pid: &str) -> io::Result<Option<SnapshotRecord>> {
    let record = decode_snapshot(&fs::read(path)?)?;
    if record.persistence_id != pid {
      return Ok(None);
    }
    (self.check_state)(&record)?;
    Ok(Some(record))
  }

  fn has_pending_dir_sync(&self) -> bool {
    self.synced_dir_sync.load(Ordering::Acquire) < self.dirty_dir_sync.load(Ordering::Acquire)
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
    atomic_write_file(self.root(), &path, &bytes, |dir| {
      let generation = self.dirty_dir_sync.fetch_add(1, Ordering::AcqRel) + 1;
      sync_parent(dir)?;
      self.synced_dir_sync.fetch_max(generation, Ordering::Release);
      Ok(())
    })
    .map_err(io_err)?;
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
    let mut removed_any = false;
    for (seq, ts, path) in self.matching_files(pid)? {
      if pred(seq, ts) && belongs_to_entity(&path, pid)? {
        match fs::remove_file(&path) {
          | Ok(()) => {
            self.dirty_dir_sync.fetch_add(1, Ordering::AcqRel);
            removed_any = true;
          },
          | Err(err) if err.kind() == io::ErrorKind::NotFound => {},
          | Err(err) => return Err(io_err(err)),
        }
      }
    }
    if removed_any || self.has_pending_dir_sync() {
      let dirty = self.dirty_dir_sync.load(Ordering::Acquire);
      sync_parent(self.root()).map_err(io_err)?;
      self.synced_dir_sync.fetch_max(dirty, Ordering::Release);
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
    BlockingPortFuture::new(
      Arc::clone(&self.stream_dispatcher),
      move || core.exec_load(&pid, criteria),
      |msg| Err(SnapshotError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let core = Arc::clone(&self.core);
    BlockingPortFuture::new(
      Arc::clone(&self.stream_dispatcher),
      move || core.exec_save(snapshot),
      |msg| Err(SnapshotError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn delete_snapshot<'a>(&'a self, pid: &'a str, seq: u64, ts: Option<u64>) -> Self::DeleteFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(
      Arc::clone(&self.stream_dispatcher),
      move || core.delete_matching(&pid, |s, t| s == seq && ts.is_none_or(|target| t == target)),
      |msg| Err(SnapshotError::IoFailure(msg.into_boxed_str())),
    )
  }

  fn delete_snapshots<'a>(&'a self, pid: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    let (pid, core) = (pid.to_owned(), Arc::clone(&self.core));
    BlockingPortFuture::new(
      Arc::clone(&self.stream_dispatcher),
      move || core.delete_matching(&pid, |s, t| criteria.matches(s, t)),
      |msg| Err(SnapshotError::IoFailure(msg.into_boxed_str())),
    )
  }
}

/// Reads the state of `record` once, so that a state that cannot be read, also because the serializer panics,
/// costs an attempt of the load as in `LocalSnapshotStore.scala:114-119`. The plugin actor reads the state of
/// the snapshot that it gets again, because a [`SnapshotRecord`] has the bytes alone.
fn deserialize(serialization: &Serialization, record: &SnapshotRecord) -> io::Result<()> {
  let serializer = SerializerId::new(record.serializer_id);
  match catch_unwind(AssertUnwindSafe(|| serialization.deserialize(&record.payload, serializer, &record.manifest))) {
    | Ok(Ok(_)) => Ok(()),
    | Ok(Err(refused)) => Err(invalid(&refused.to_string())),
    | Err(panic) => {
      let error = ActorError::from_panic_payload(panic);
      let refused = invalid(&error.to_string());
      // The error owns what the serializer threw, whose drop may panic too.
      ignore_unwind(|| drop(error));
      Err(refused)
    },
  }
}

/// Logs each failure as the `log` of the plugin actor, which Pekko's store gets from `ActorLogging`
/// (`LocalSnapshotStore.scala:40,121`). The event has the path of that actor and the type of the store,
/// and the logging filter of the system can turn it down (`Logging.scala:583-586`).
///
/// The system owns the plugin actor, and that one the store, so the store must not own the system. A
/// load that still runs when the system is gone writes to standard error.
fn write_to_log(system: &WeakActorSystem, config_path: &str) -> impl Fn(&SnapshotLoadFailure<'_>) + use<> {
  let source = format!("{}system/{config_path}", system.dead_letters().path().root());
  let log_class = Some(ActorLogClass::of::<LocalSnapshotStore>());
  let system = system.clone();
  move |failure| match system.event_stream() {
    | Some(stream) if stream.logging_filter().is_error_enabled(log_class, &source) => {
      let cause = FailureCause::from_actor_error(ActorError::custom(failure.owned_error()));
      let error = Error::with_failure_cause(&cause, source.clone(), ACTOR_LOG_CLASS, &failure.summary());
      stream.publish(error.with_diagnostics(empty_mdc(), log_class));
    },
    | Some(_) => {},
    | None => write_to_standard_error(failure),
  }
}

fn write_to_standard_error(failure: &SnapshotLoadFailure<'_>) {
  // A process whose standard error is closed loses the line.
  writeln!(io::stderr().lock(), "fraktor: {failure}").unwrap_or(());
}

fn parse_name(name: &str, prefix: &str) -> Option<(u64, u64)> {
  let (seq, ts) = name.strip_prefix(prefix)?.strip_suffix(".snap")?.split_once('_')?;
  Some((seq.parse().ok()?, ts.parse().ok()?))
}

fn belongs_to_entity(path: &Path, pid: &str) -> Result<bool, SnapshotError> {
  if pid.len() <= 64 {
    return Ok(true);
  }
  let bytes = match fs::read(path) {
    | Ok(bytes) => bytes,
    | Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
    | Err(err) => return Err(io_err(err)),
  };
  Ok(decode_snapshot(&bytes).map_err(io_err)?.persistence_id == pid)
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
