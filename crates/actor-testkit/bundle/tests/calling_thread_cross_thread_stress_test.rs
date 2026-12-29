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

//! Sends to a probe from other threads while the test thread waits and
//! drives the system, many times over (#259). The probe's test actor runs on
//! the calling-thread dispatcher, so a sender that finds the permit free runs
//! it on its own thread, and the test thread that drives meanwhile waits for
//! that run instead of failing.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::thread;

use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const ROUNDS: usize = 20;
const SENDERS: usize = 4;

#[test]
fn probes_receive_what_other_threads_send_while_the_test_thread_waits() {
  for round in 0..ROUNDS {
    let mut spec = FraktorSpec::new("CallingThreadCrossThreadStress");
    let mut probe = TestProbe::new(spec.system_mut());
    let target = probe.ref_handle();
    let senders: Vec<_> = (0..SENDERS)
      .map(|sender| {
        let target = target.clone();
        thread::spawn(move || target.tell(sender, target.clone()))
      })
      .collect();
    let mut received: Vec<usize> = (0..SENDERS).map(|_| probe.expect_msg_type::<usize>()).collect();
    for sender in senders {
      sender.join().unwrap_or_else(|_| panic!("round {round}: a sending thread failed"));
    }
    received.sort_unstable();
    assert_eq!(received, (0..SENDERS).collect::<Vec<_>>(), "round {round}");
    probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
    spec.terminate();
  }
}

#[test]
fn the_test_thread_drives_while_other_threads_send_to_a_probe() {
  for round in 0..ROUNDS {
    let mut spec = FraktorSpec::new("CallingThreadCrossThreadDrive");
    let mut probe = TestProbe::new(spec.system_mut());
    let target = probe.ref_handle();
    let senders: Vec<_> = (0..SENDERS)
      .map(|sender| {
        let target = target.clone();
        thread::spawn(move || {
          for message in 0..10usize {
            target.tell(sender * 10 + message, target.clone());
          }
        })
      })
      .collect();
    for _ in 0..50 {
      spec.system_mut().run_until_idle();
    }
    for sender in senders {
      sender.join().unwrap_or_else(|_| panic!("round {round}: a sending thread failed"));
    }
    let mut received: Vec<usize> = (0..SENDERS * 10).map(|_| probe.expect_msg_type::<usize>()).collect();
    received.sort_unstable();
    assert_eq!(received, (0..SENDERS * 10).collect::<Vec<_>>(), "round {round}");
    spec.terminate();
  }
}
