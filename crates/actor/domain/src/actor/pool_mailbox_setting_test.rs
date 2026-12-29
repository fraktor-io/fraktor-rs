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

use super::PoolMailboxSetting;
use crate::actor::PoolMailboxDecision::{DefaultQueue, Named, NotResolved, WrongType};

#[test]
fn only_an_absent_or_null_mailbox_uses_the_default_queue() {
  assert_eq!(PoolMailboxSetting::Missing { has_children: false }.classify(), DefaultQueue);
  assert_eq!(PoolMailboxSetting::Null.classify(), DefaultQueue);
  assert_eq!(PoolMailboxSetting::Missing { has_children: true }.classify(), WrongType);
  assert_eq!(PoolMailboxSetting::Object.classify(), WrongType);
  assert_eq!(PoolMailboxSetting::List.classify(), WrongType);
}

#[test]
fn the_mailbox_name_preserves_the_scalar_spelling() {
  for text in ["", " custom ", "箱"] {
    assert_eq!(PoolMailboxSetting::Text(text).classify(), Named(text));
  }
  assert_eq!(PoolMailboxSetting::Number("1.50").classify(), Named("1.50"));
  assert_eq!(PoolMailboxSetting::Boolean(true).classify(), Named("true"));
  assert_eq!(PoolMailboxSetting::Boolean(false).classify(), Named("false"));
}

#[test]
fn an_unresolved_mailbox_cannot_select_a_queue() {
  assert_eq!(PoolMailboxSetting::Substitution.classify(), NotResolved);
  assert_eq!(PoolMailboxSetting::DelayedMerge.classify(), NotResolved);
}
