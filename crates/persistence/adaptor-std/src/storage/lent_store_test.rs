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

use std::sync::Arc;

use super::LentStore;

#[test]
fn the_store_closes_with_the_last_incarnation_that_has_it() {
  let store = Arc::new(());
  let open = Arc::downgrade(&store);
  let lent = LentStore::new(store);
  let first = lent.lend().expect("the first start");
  let second = lent.lend().expect("a restart");
  drop(first);
  assert!(open.upgrade().is_some(), "the second incarnation keeps the store open");
  drop(second);
  assert!(open.upgrade().is_none(), "the recipe does not keep the store open");
  assert_eq!(lent.lend().expect_err("no store is left").message(), "the plugin has closed its store");
}
