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

//! Decide when an effect can execute its continuation.
use super::EffectKind;

/// Host operations required by an effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectDispatchPlan {
  /// Wait for journal confirmation.
  pub writes_journal: bool,
  /// Report the command to the event stream.
  pub publishes_unhandled: bool,
  /// Queue the command in the user stash.
  pub stashes_command: bool,
  /// Terminate after callbacks.
  pub stops_after_side_effects: bool,
  /// Request a drain of the user stash.
  pub unstashes_after_side_effects: bool,
  /// The combination is expressible by the typed builders.
  pub valid: bool,
}

/// Classifies the primary effect and terminal directives in one pass.
#[must_use]
pub const fn classify_effect_dispatch(kind: EffectKind, has_stop: bool, has_unstash: bool) -> EffectDispatchPlan {
  let (write, report, stash) = match kind {
    | EffectKind::Persist { event_count } => (event_count != 0, false, false),
    | EffectKind::PersistNothing => (false, false, false),
    | EffectKind::Unhandled => (false, true, false),
    | EffectKind::Stash => (false, false, true),
  };
  EffectDispatchPlan {
    writes_journal: write,
    publishes_unhandled: report,
    stashes_command: stash,
    stops_after_side_effects: has_stop && !stash,
    unstashes_after_side_effects: has_unstash,
    valid: !(stash && has_stop),
  }
}
