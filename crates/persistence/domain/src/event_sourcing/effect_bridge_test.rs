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

use super::{classify_effect_dispatch, EffectKind};

#[test]
fn journal_and_command_dispositions_are_exclusive() {
  for stop in [true, false] {
    for unstash in [true, false] {
      for (kind, write, report, stash) in [
        (EffectKind::Persist { event_count: 0 }, false, false, false),
        (EffectKind::Persist { event_count: usize::MAX }, true, false, false),
        (EffectKind::PersistNothing, false, false, false),
        (EffectKind::Unhandled, false, true, false),
        (EffectKind::Stash, false, false, true),
      ] {
        let p = classify_effect_dispatch(kind, stop, unstash);
        assert_eq!((p.writes_journal, p.publishes_unhandled, p.stashes_command), (write, report, stash));
        assert_eq!(
          (p.valid, p.stops_after_side_effects, p.unstashes_after_side_effects),
          (!(stash && stop), stop && !stash, unstash)
        );
      }
    }
  }
}
