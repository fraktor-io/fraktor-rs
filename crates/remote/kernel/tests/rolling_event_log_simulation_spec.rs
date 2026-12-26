// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/RollingEventLogSimulationSpec.scala`
//! (Pekko v2.0.0, #443).

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::event_log::RollingEventLog;

struct Writer {
  id: u8,
  total: u8,
  pc: u8,
  writes: u8,
  slot: usize,
  ptr: usize,
}

impl Writer {
  const fn new(id: u8, total: u8) -> Self {
    Self { id, total, pc: 0, writes: 0, slot: 0, ptr: 0 }
  }

  fn step(&mut self, log: &mut RollingEventLog) {
    match self.pc {
      | 0 => {
        let (_, slot) = log.advance_header();
        self.slot = slot;
        self.ptr = slot + 1;
        self.pc = 1;
      },
      | 1 => self.pc = if log.try_mark_dirty(self.slot) { 2 } else { 0 },
      | 2 => {
        log.write_byte(self.ptr, self.id);
        self.ptr += 1;
        self.pc = 3;
      },
      | 3 | 4 => {
        log.write_byte(self.ptr, self.writes + 1);
        self.ptr += 1;
        self.pc += 1;
      },
      | _ => {
        log.commit(self.slot);
        self.pc = 0;
        self.writes += 1;
      },
    }
  }
}

#[test]
fn ensure_write_consistency_in_simulation() {
  let mut log = RollingEventLog::new(8);
  let mut writers: Vec<Writer> = (0_u8..6).map(|id| Writer::new(id, 100)).collect();
  let mut active = writers.len();
  let mut seed = 0x5EED_4430_0000_0001_u64;

  while active > 0 {
    let idx = loop {
      seed ^= seed << 13;
      seed ^= seed >> 7;
      seed ^= seed << 17;
      let candidate = usize::try_from(seed).unwrap_or(0) % writers.len();
      if writers[candidate].writes < writers[candidate].total {
        break candidate;
      }
    };
    writers[idx].step(&mut log);
    if writers[idx].writes == writers[idx].total {
      active -= 1;
    }
    assert!(log.check_no_partial_writes(), "partial write visible in committed slot");
    let counts: Vec<u8> = writers.iter().map(|w| w.writes).collect();
    assert!(log.check_committed_records(&counts), "invalid or duplicate committed writer record");
  }
  assert!(log.all_records_committed(), "all slots must be committed after simulation");
}
