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

use super::{TcpCoalescePolicy, TcpWriteAction};

#[test]
fn disabled_or_already_full_sends_without_a_probe() {
  for (rounds, limit, size) in [(0, 1, 0), (1, 0, 0), (1, 3, 4), (u32::MAX, usize::MAX, usize::MAX)] {
    let mut p = TcpCoalescePolicy::new(rounds, limit);
    assert_eq!((p.coalesce_writes(), p.write_buffer_size()), (rounds, limit));
    assert_eq!(p.on_push(size, size), TcpWriteAction::FlushNow);
    assert!(p.is_write_in_progress());
    assert!(!p.is_delay_pending());
    assert_eq!(p.on_push(0, 1), TcpWriteAction::BufferOnly);
    assert_eq!(p.on_write_ack(size.max(1)), TcpWriteAction::FlushNow);
    assert_eq!(p.on_write_ack(0), TcpWriteAction::MarkIdle);
    assert_eq!(p, TcpCoalescePolicy::new(rounds, limit));
  }
}

#[test]
fn probes_stop_on_idle_full_or_last_round() {
  for (rounds, next) in [(1, 2), (2, 1), (2, 3), (2, usize::MAX)] {
    let mut p = TcpCoalescePolicy::new(rounds, 3);
    assert_eq!(p.on_push(0, 1), TcpWriteAction::ScheduleDelay);
    assert_eq!(p.on_push(1, next), TcpWriteAction::BufferOnly);
    assert_eq!(p.on_write_delay_ack(next), TcpWriteAction::FlushNow);
    assert_eq!(p.on_write_ack(1), TcpWriteAction::ScheduleDelay);
    assert_eq!(p.delay_countdown(), rounds);
    assert_eq!(p.previous_buffer_len(), 1);
  }
}

#[test]
fn growth_spends_one_round_and_stale_events_do_nothing() {
  let initial = TcpCoalescePolicy::new(u32::MAX, usize::MAX);
  let mut p = initial;
  assert_eq!(p.on_push(0, 0), TcpWriteAction::ScheduleDelay);
  assert_eq!(p.on_write_ack(0), TcpWriteAction::BufferOnly);
  assert_eq!(p.on_write_delay_ack(1), TcpWriteAction::ScheduleDelay);
  assert_eq!(p.delay_countdown(), u32::MAX - 1);
  assert_eq!(p.previous_buffer_len(), 1);
  assert!(p.is_delay_pending());
  p.clear();
  assert_eq!(p.on_write_delay_ack(0), TcpWriteAction::BufferOnly);
  assert_eq!(p.on_write_ack(1), TcpWriteAction::BufferOnly);
  assert_eq!(p, initial);
}

#[test]
fn first_element_probes_even_when_full_but_queued_full_batches_flush_on_ack() {
  for (limit, size) in [(1, 1), (3, 4), (usize::MAX, usize::MAX)] {
    let mut p = TcpCoalescePolicy::new(2, limit);
    assert_eq!(p.on_push(0, size), TcpWriteAction::ScheduleDelay);
    assert_eq!(p.previous_buffer_len(), size);
    assert_eq!(p.on_write_delay_ack(size), TcpWriteAction::FlushNow);
    assert_eq!(p.on_push(0, size), TcpWriteAction::BufferOnly);
    assert_eq!(p.on_write_ack(size), TcpWriteAction::FlushNow);
    assert_eq!(p.on_write_ack(0), TcpWriteAction::MarkIdle);
  }
}
