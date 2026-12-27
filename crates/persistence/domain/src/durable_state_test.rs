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

use super::{CommandDisposition, EffectPlan, PrimaryEffect, SideEffectOutcome, StoreOperation};
use crate::event_sourcing::effect_bridge::SideEffectKind;

#[test]
fn only_persist_and_delete_call_the_store() {
  for (effect, store, command) in [
    (PrimaryEffect::Persist(7), StoreOperation::Upsert(7), CommandDisposition::Consumed),
    (PrimaryEffect::Delete, StoreOperation::Delete, CommandDisposition::Consumed),
    (PrimaryEffect::PersistNothing, StoreOperation::Nothing, CommandDisposition::Consumed),
    (PrimaryEffect::Unhandled, StoreOperation::Nothing, CommandDisposition::Unhandled),
    (PrimaryEffect::Stash, StoreOperation::Nothing, CommandDisposition::Stashed),
  ] {
    assert_eq!(EffectPlan::of(effect), EffectPlan { store, command });
  }
}

#[test]
fn a_stop_and_an_unstash_outlive_every_later_step() {
  let steps: [SideEffectKind; 4] =
    [SideEffectKind::Callback(()), SideEffectKind::Reply(()), SideEffectKind::UnstashAll, SideEffectKind::Stop];
  for first in &steps {
    for second in &steps {
      let outcome = SideEffectOutcome::NONE.after(first).after(second);
      let has = |step: SideEffectKind| [*first, *second].contains(&step);
      assert_eq!(outcome.stops, has(SideEffectKind::Stop));
      assert_eq!(outcome.unstashes, has(SideEffectKind::UnstashAll));
    }
  }
}
