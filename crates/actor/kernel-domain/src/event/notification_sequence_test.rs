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

use super::NotificationSequence;

#[test]
fn removing_a_classifier_blocks_all_later_notifications() {
  let blocked = NotificationSequence::InOrder.after_dissociation(true);
  for key_present in [false, true] {
    let later = blocked.after_dissociation(key_present);
    assert!(!later.processes_notifications());
    assert!(!later.emits_unregister_debug(true));
  }
}

#[test]
fn ordinary_dissociation_keeps_watch_processing_and_respects_debug_settings() {
  let next = NotificationSequence::InOrder.after_dissociation(false);
  assert!(next.processes_notifications());
  assert!(next.emits_unregister_debug(true));
  assert!(!next.emits_unregister_debug(false));
}
