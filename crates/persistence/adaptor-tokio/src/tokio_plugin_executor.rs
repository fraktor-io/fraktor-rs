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

//! Ownership and shutdown of the persistence workers.

use std::{
  io,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, JoinHandle},
};

use tokio::runtime::{Builder, Handle};

use crate::plugin_workers::PluginWorkers;

/// Owns the Tokio workers shared by journal and snapshot plugins.
///
/// Keep this owner alive while the plugins accept work. Dropping it closes admission
/// immediately. A separate thread drains accepted calls and shuts down the runtime.
/// Share the owner through an `Arc` to close admission on the last drop.
pub struct TokioPluginExecutor {
  pub(crate) executor: PluginWorkers,
  shutdown: Option<JoinHandle<()>>,
}

impl TokioPluginExecutor {
  /// Starts `workers` named Tokio workers with timers and network I/O enabled.
  ///
  /// # Errors
  ///
  /// Returns an error if the runtime or any of its threads cannot start.
  pub fn new(workers: NonZeroUsize) -> io::Result<Self> {
    let (ready, startup) = mpsc::sync_channel(1);
    let (admission, drained) = mpsc::channel::<()>();
    let shutdown = thread::Builder::new().name("fraktor-persistence-shutdown".into()).spawn(move || {
      let next = AtomicUsize::new(0);
      let pool = Builder::new_multi_thread()
        .worker_threads(workers.get())
        .thread_name_fn(move || format!("fraktor-persistence-tokio-{}", next.fetch_add(1, Ordering::Relaxed)))
        .enable_all()
        .build();
      match pool {
        | Ok(pool) => {
          if ready.send(Ok(pool.handle().clone())).is_ok() {
            // Only disconnection matters. Each accepted task owns one sender until it ends.
            let _disconnected = drained.recv();
          }
          drop(pool);
        },
        | Err(error) => drop(ready.send(Err(error))),
      }
    })?;
    let handle = startup.recv().map_err(|_| io::Error::other("Tokio worker startup failed"))??;
    let executor = PluginWorkers { handle, admission: Arc::new(Mutex::new(Some(admission))) };
    Ok(Self { executor, shutdown: Some(shutdown) })
  }

  /// Closes admission and blocks until all accepted calls and the runtime have ended.
  ///
  /// Call this from a separate thread that no outstanding operation depends on.
  /// Drive or drop unpolled port futures before waiting.
  ///
  /// # Errors
  ///
  /// Returns an error on the plugin runtime itself or if the shutdown thread panicked.
  pub fn shutdown_and_wait(mut self) -> io::Result<()> {
    self.executor.close();
    if Handle::try_current().is_ok_and(|current| current.id() == self.executor.handle.id()) {
      return Err(io::Error::other("cannot wait for the current plugin runtime"));
    }
    if let Some(thread) = self.shutdown.take() {
      thread.join().map_err(|_| io::Error::other("Tokio runtime shutdown failed"))?;
    }
    Ok(())
  }
}

impl Drop for TokioPluginExecutor {
  fn drop(&mut self) {
    self.executor.close();
  }
}
