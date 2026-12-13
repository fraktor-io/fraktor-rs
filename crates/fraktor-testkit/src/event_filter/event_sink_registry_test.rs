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

use fraktor_actor_kernel::kernel::actor::Props;

use super::*;
use crate::fraktorspec::FraktorSpec;

#[test]
fn testkit_dead_letter_warning_uses_recipient_log_class() {
  let mut spec = FraktorSpec::new("DeadLetterWarningClass");
  let sender = spec.system().dead_letters();
  let actor = spec.system_mut().actor_of(Props::empty());
  let missing = spec.system().resolve_actor_ref(&actor.path().with_child("missing"));
  let registry = EventSinkRegistry::new();

  for (recipient, log_class) in [(sender.clone(), -1), (actor, -2), (missing, 0)] {
    let letter = DeadLetter::new("boom", sender.clone(), recipient.clone());
    let warning =
      registry.unfiltered_dead_letter_warning(&letter, DeadLetterKind::WithoutSender, CountSource::Sink).unwrap();
    assert_eq!(warning.log_source(), recipient.path().to_string());
    assert_eq!(warning.log_class(), log_class);
  }
}
