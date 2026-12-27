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

use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};

/// The number of threads each executor starts.
pub(crate) const THREADS: usize = 2;

/// Makes fixed pools of named threads that end once their pool shuts down
/// and its queue is empty, and keeps the handle of every thread, so that a
/// test counts the threads that have not ended (design doc §4.3 T8).
#[derive(Default)]
pub(crate) struct JoinedThreadsFactory {
  threads: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl JoinedThreadsFactory {
  /// The threads whose name starts with one of `prefixes` and that have not ended.
  pub(crate) fn running(&self, prefixes: &[&str]) -> usize {
    self
      .threads
      .lock()
      .unwrap()
      .iter()
      .filter(|handle| !handle.is_finished())
      .filter(|handle| handle.thread().name().is_some_and(|name| prefixes.iter().any(|p| name.starts_with(p))))
      .count()
  }
}

/// A pool whose threads end when its queue closes.
struct JoinedThreads {
  queue: Mutex<Option<mpsc::Sender<Runnable>>>,
}

impl DispatcherExecutor for JoinedThreads {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    match self.queue.lock().unwrap().as_ref() {
      | Some(queue) => queue.send(task).map_err(|refused| RejectedExecution::new(refused.0).into()),
      | None => Err(RejectedExecution::new(task).into()),
    }
  }

  fn shutdown(&self) {
    drop(self.queue.lock().unwrap().take());
  }
}

impl DispatcherExecutorFactory for JoinedThreadsFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let (queue, tasks) = mpsc::channel::<Runnable>();
    let tasks = Arc::new(Mutex::new(tasks));
    let mut threads = self.threads.lock().unwrap();
    for number in 1..=THREADS {
      let tasks = Arc::clone(&tasks);
      let worker = move || loop {
        let next = tasks.lock().unwrap().recv();
        match next {
          | Ok(task) => task.run(),
          | Err(_) => return,
        }
      };
      threads.push(thread::Builder::new().name(format!("{name}-{number}")).spawn(worker).unwrap());
    }
    Box::new(JoinedThreads { queue: Mutex::new(Some(queue)) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}
