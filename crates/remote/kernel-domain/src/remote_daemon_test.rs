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

use super::{ChildMatch, CreateRequest, CreateVerdict, DaemonLifecycle, SupervisorWatch};

const ADMITTED: CreateRequest = CreateRequest { is_untrusted: false, is_class_allowed: true, is_remote_path: true };

#[test]
fn a_deployment_is_refused_for_the_first_reason() {
  let running = DaemonLifecycle::RUNNING;
  let ending = running.terminate();
  let every_reason = CreateRequest { is_untrusted: true, is_class_allowed: false, is_remote_path: false };
  let trusted = CreateRequest { is_untrusted: false, ..every_reason };
  let allowed = CreateRequest { is_class_allowed: true, ..trusted };
  for (request, expected) in [
    (every_reason, CreateVerdict::Untrusted),
    (trusted, CreateVerdict::ClassNotAllowed),
    (allowed, CreateVerdict::OtherPath),
    (ADMITTED, CreateVerdict::Terminating),
  ] {
    assert_eq!(ending.admit(request), (ending, expected));
  }
  assert_eq!(running.admit(ADMITTED).1, CreateVerdict::Create);
}

#[test]
fn the_hook_waits_for_children_and_for_a_creation_under_way() {
  let (creating, _) = DaemonLifecycle::RUNNING.admit(ADMITTED);
  assert!(!creating.is_hook_done(false), "no hook has arrived");
  let ending = creating.terminate();
  assert!(ending.is_terminating());
  assert!(!ending.is_hook_done(false), "the creation may still add a child");
  assert!(!ending.end_creation().is_hook_done(true));
  assert!(ending.end_creation().is_hook_done(false));
  assert_eq!(DaemonLifecycle::RUNNING.end_creation(), DaemonLifecycle::RUNNING);
}

#[test]
fn a_supervisor_is_watched_from_its_first_child_to_its_last() {
  assert_eq!(SupervisorWatch::on_added(false), SupervisorWatch::Watch);
  assert_eq!(SupervisorWatch::on_added(true), SupervisorWatch::Keep);
  assert_eq!(SupervisorWatch::on_removed(true, true), SupervisorWatch::Keep);
  assert_eq!(SupervisorWatch::on_removed(true, false), SupervisorWatch::Unwatch);
  assert_eq!(SupervisorWatch::on_removed(false, false), SupervisorWatch::Keep);
}

#[test]
fn a_path_without_a_uid_names_any_incarnation() {
  assert_eq!(ChildMatch::of(0, 7), ChildMatch::Same);
  assert_eq!(ChildMatch::of(7, 7), ChildMatch::Same);
  assert_eq!(ChildMatch::of(8, 7), ChildMatch::OtherIncarnation);
}
