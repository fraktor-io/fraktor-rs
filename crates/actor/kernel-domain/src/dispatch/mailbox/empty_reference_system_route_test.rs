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

use super::{ClosedSystemMessageKind as Kind, EmptyReferenceSystemRoute as Route};

/// `EmptyLocalActorRef.sendSystemMessage` and `specialHandle` (`ActorRef.scala:651-654, 665-692`).
#[test]
fn an_empty_reference_answers_publishes_or_ignores_a_system_message() {
  for (is_watchee, is_watcher) in [(false, false), (false, true), (true, false), (true, true)] {
    let decide = |kind| Route::decide(kind, is_watchee, is_watcher);
    let case = (is_watchee, is_watcher);

    let answer = if case == (true, false) { Route::ReplyDeathWatchNotification } else { Route::Ignore };
    assert_eq!(decide(Kind::Watch), answer, "{case:?}");

    let suppressed = [Kind::Terminate, Kind::DeathWatchNotification];
    assert_eq!(suppressed.map(decide), [Route::PublishSuppressedDeadLetter; 2], "{case:?}");

    let ignored =
      [Kind::Unwatch, Kind::Create, Kind::Suspend, Kind::Resume, Kind::Recreate, Kind::Failed, Kind::Supervise];
    assert_eq!(ignored.map(decide), [Route::Ignore; 7], "{case:?}");
  }
}

/// `DeadLetterActorRef.specialHandle` (`ActorRef.scala:717-724`).
#[test]
fn dead_letters_answer_a_watch_of_others_and_treat_the_rest_as_an_empty_reference() {
  for (is_watchee, is_watcher) in [(false, false), (false, true), (true, false), (true, true)] {
    let decide = |kind| Route::decide_at_dead_letters(kind, is_watchee, is_watcher);
    let case = (is_watchee, is_watcher);

    let answer = if case == (false, false) { Route::ReplyDeathWatchNotification } else { Route::Ignore };
    assert_eq!(decide(Kind::Watch), answer, "{case:?}");

    let suppressed = [Kind::Terminate, Kind::DeathWatchNotification];
    assert_eq!(suppressed.map(decide), [Route::PublishSuppressedDeadLetter; 2], "{case:?}");

    let ignored =
      [Kind::Unwatch, Kind::Create, Kind::Suspend, Kind::Resume, Kind::Recreate, Kind::Failed, Kind::Supervise];
    assert_eq!(ignored.map(decide), [Route::Ignore; 7], "{case:?}");
  }
}
