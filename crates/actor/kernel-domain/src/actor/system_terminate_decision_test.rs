// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::SystemTerminateDecision;

#[test]
fn decide_covers_all_eight_input_combinations() {
  assert_eq!(SystemTerminateDecision::decide(false, false, false), SystemTerminateDecision::DoNothing);
  assert_eq!(SystemTerminateDecision::decide(false, false, true), SystemTerminateDecision::DoNothing);
  assert_eq!(SystemTerminateDecision::decide(false, true, false), SystemTerminateDecision::ExitImmediately);
  assert_eq!(SystemTerminateDecision::decide(false, true, true), SystemTerminateDecision::ExitImmediately);
  assert_eq!(SystemTerminateDecision::decide(true, false, false), SystemTerminateDecision::TerminateOnly);
  assert_eq!(SystemTerminateDecision::decide(true, false, true), SystemTerminateDecision::TerminateOnly);
  assert_eq!(SystemTerminateDecision::decide(true, true, false), SystemTerminateDecision::TerminateAndExit);
  assert_eq!(SystemTerminateDecision::decide(true, true, true), SystemTerminateDecision::TerminateOnly);
}

#[test]
fn should_exit_now_requires_exit_process_and_no_active_shutdown_hook() {
  assert!(!SystemTerminateDecision::should_exit_now(false, false));
  assert!(!SystemTerminateDecision::should_exit_now(false, true));
  assert!(SystemTerminateDecision::should_exit_now(true, false));
  assert!(!SystemTerminateDecision::should_exit_now(true, true));
}

#[test]
fn runs_shutdown_unless_it_is_off_or_the_system_aborts() {
  assert!(!SystemTerminateDecision::runs_shutdown(false, false));
  assert!(!SystemTerminateDecision::runs_shutdown(false, true));
  assert!(SystemTerminateDecision::runs_shutdown(true, false));
  assert!(!SystemTerminateDecision::runs_shutdown(true, true));
}
