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

use super::{SystemGuardianAction, SystemGuardianEvent, SystemGuardianPhase};

#[test]
fn running_phase_handles_registration_stop_child_and_user_termination() {
  assert_eq!(
    SystemGuardianPhase::Running
      .transition(SystemGuardianEvent::RegisterHook { from_dead_letters: true, is_self: false }),
    (SystemGuardianPhase::Running, SystemGuardianAction::Unhandled)
  );
  assert_eq!(
    SystemGuardianPhase::Running
      .transition(SystemGuardianEvent::RegisterHook { from_dead_letters: false, is_self: true }),
    (SystemGuardianPhase::Running, SystemGuardianAction::Ignore)
  );
  assert_eq!(
    SystemGuardianPhase::Running
      .transition(SystemGuardianEvent::RegisterHook { from_dead_letters: false, is_self: false }),
    (SystemGuardianPhase::Running, SystemGuardianAction::RegisterAndWatchHook)
  );
  assert_eq!(
    SystemGuardianPhase::Running.transition(SystemGuardianEvent::StopChild),
    (SystemGuardianPhase::Running, SystemGuardianAction::StopChild)
  );
  assert_eq!(
    SystemGuardianPhase::Running.transition(SystemGuardianEvent::HookTerminated { remaining_hooks_after_removal: 0 }),
    (SystemGuardianPhase::Running, SystemGuardianAction::RemoveHook)
  );
  assert_eq!(
    SystemGuardianPhase::Running.transition(SystemGuardianEvent::HookDone { remaining_hooks_after_removal: 0 }),
    (SystemGuardianPhase::Running, SystemGuardianAction::Unhandled)
  );
  assert_eq!(
    SystemGuardianPhase::Running.transition(SystemGuardianEvent::UserTerminated { has_hooks: true }),
    (SystemGuardianPhase::Terminating, SystemGuardianAction::NotifyHooks)
  );
  assert_eq!(
    SystemGuardianPhase::Running.transition(SystemGuardianEvent::UserTerminated { has_hooks: false }),
    (SystemGuardianPhase::Stopped, SystemGuardianAction::StopLoggersAndSelf)
  );
}

#[test]
fn terminating_phase_waits_for_last_hook_and_leaves_register_and_stop_child_unhandled() {
  assert_eq!(
    SystemGuardianPhase::Terminating
      .transition(SystemGuardianEvent::RegisterHook { from_dead_letters: false, is_self: false }),
    (SystemGuardianPhase::Terminating, SystemGuardianAction::Unhandled)
  );
  assert_eq!(
    SystemGuardianPhase::Terminating.transition(SystemGuardianEvent::StopChild),
    (SystemGuardianPhase::Terminating, SystemGuardianAction::Unhandled)
  );
  assert_eq!(
    SystemGuardianPhase::Terminating.transition(SystemGuardianEvent::HookDone { remaining_hooks_after_removal: 1 }),
    (SystemGuardianPhase::Terminating, SystemGuardianAction::RemoveHook)
  );
  assert_eq!(
    SystemGuardianPhase::Terminating
      .transition(SystemGuardianEvent::HookTerminated { remaining_hooks_after_removal: 2 }),
    (SystemGuardianPhase::Terminating, SystemGuardianAction::RemoveHook)
  );
  assert_eq!(
    SystemGuardianPhase::Terminating.transition(SystemGuardianEvent::HookDone { remaining_hooks_after_removal: 0 }),
    (SystemGuardianPhase::Stopped, SystemGuardianAction::StopLoggersAndSelf)
  );
  assert_eq!(
    SystemGuardianPhase::Terminating
      .transition(SystemGuardianEvent::HookTerminated { remaining_hooks_after_removal: 0 }),
    (SystemGuardianPhase::Stopped, SystemGuardianAction::StopLoggersAndSelf)
  );
}

#[test]
fn stopped_phase_never_stops_again() {
  for event in [
    SystemGuardianEvent::RegisterHook { from_dead_letters: false, is_self: false },
    SystemGuardianEvent::StopChild,
    SystemGuardianEvent::UserTerminated { has_hooks: false },
    SystemGuardianEvent::HookTerminated { remaining_hooks_after_removal: 0 },
    SystemGuardianEvent::HookDone { remaining_hooks_after_removal: 0 },
    SystemGuardianEvent::Other,
  ] {
    let (next, action) = SystemGuardianPhase::Stopped.transition(event);
    assert_eq!(next, SystemGuardianPhase::Stopped);
    assert_ne!(action, SystemGuardianAction::StopLoggersAndSelf);
    assert_ne!(action, SystemGuardianAction::NotifyHooks);
  }
}
