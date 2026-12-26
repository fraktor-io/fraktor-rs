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
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_testkit::{dilated, tck::file_dispatcher};

use super::SerialTaskExecutor;

const SENDERS: usize = 4;
const TASKS: usize = 200;

#[test]
fn tasks_of_many_threads_run_one_at_a_time_in_the_order_of_each_thread() {
  let line = Arc::new(SerialTaskExecutor::new(file_dispatcher()));
  let busy = Arc::new(AtomicBool::new(false));
  let (ran, order) = mpsc::channel();
  let senders: Vec<_> = (0..SENDERS)
    .map(|sender| {
      let (line, busy, ran) = (Arc::clone(&line), Arc::clone(&busy), ran.clone());
      thread::spawn(move || {
        for number in 0..TASKS {
          let (busy, ran) = (Arc::clone(&busy), ran.clone());
          line.execute(Box::new(move || {
            let overlaps = busy.swap(true, Ordering::AcqRel);
            thread::yield_now();
            busy.store(false, Ordering::Release);
            ran.send((sender, number, overlaps)).expect("the test waits");
          }));
        }
      })
    })
    .collect();
  let mut next = [0; SENDERS];
  for _ in 0..SENDERS * TASKS {
    let (sender, number, overlaps) = order.recv_timeout(dilated(Duration::from_secs(5))).expect("no task is lost");
    assert!(!overlaps, "task {number} of sender {sender} ran next to another one");
    assert_eq!(number, next[sender], "sender {sender}");
    next[sender] += 1;
  }
  senders.into_iter().for_each(|sender| sender.join().expect("the sending thread"));
}
