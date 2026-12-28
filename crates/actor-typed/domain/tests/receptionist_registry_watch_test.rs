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

//! The watches `Registry` asks for, one per role across all keys
//! (`LocalReceptionist.scala:185-206,224-231`).

use fraktor_actor_typed_domain::receptionist::Registry;

#[test]
fn registry_asks_for_the_first_watch_of_each_role_only() {
  let mut registry = Registry::default();
  assert!(registry.register(&0, 0, ()));
  assert!(!registry.register(&0, 0, ()));
  assert!(!registry.register(&1, 0, ()));
  assert_eq!(registry.deregister(&2, &0), Some(false));
  assert_eq!(registry.deregister(&0, &0), Some(false));
  assert_eq!(registry.deregister(&1, &0), Some(true));
  assert_eq!(registry.deregister(&1, &0), None);

  assert!(registry.subscribe(&0, 0, ()));
  assert!(!registry.subscribe(&0, 0, ()));
  assert!(!registry.subscribe(&1, 0, ()));
  assert!(registry.register(&0, 0, ()));
}
