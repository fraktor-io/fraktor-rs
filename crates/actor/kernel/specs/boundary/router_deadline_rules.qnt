// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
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

// What the executor promises the routers for the deadline of a request: it ends once, by a reply or by its
// expiry, the expiry comes neither early nor on another thread than Pekko's, and only a dispatcher that
// refuses the expiry of tail chopping loses it.
//
// Request 0 is the ask of a scatter-gather routee. Request 1 is a tail-chopping one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-745, actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-112
// spec: actor-tests/src/test/scala/org/apache/pekko/routing/TailChoppingSpec.scala:90-135
// Differences: none.
module router_deadline_rules {
  // fraktor-added: the requests of the model, one of each router.
  pure val REQUESTS = Set(0, 1)

  // fraktor-added: which deadlines wait, what the routers saw, and each broken promise, kept once it is broken.
  type Contract = {
    waiting: int -> bool,
    expired: int -> int,
    // A deadline was set over one that waits, or ended without one that waits.
    twice: bool,
    early: bool,
    elsewhere: bool,
    dropped: bool,
  }

  // fraktor-added: no request waits.
  pure val initial: Contract = {
    waiting: REQUESTS.mapBy(_ => false),
    expired: REQUESTS.mapBy(_ => 0),
    twice: false, early: false, elsewhere: false, dropped: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-728
  pure def books(c: Contract, request: int): Contract =
    { ...c, waiting: c.waiting.set(request, true), twice: c.twice or c.waiting.get(request) }

  // fraktor-added: the deadline that waits is over.
  pure def ends(c: Contract, request: int): Contract =
    { ...c, waiting: c.waiting.set(request, false), twice: c.twice or not(c.waiting.get(request)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:728-741
  pure def expires(c: Contract, request: int, early: bool, elsewhere: bool): Contract = {
    ...ends(c, request),
    expired: c.expired.set(request, c.expired.get(request) + 1),
    early: c.early or early,
    elsewhere: c.elsewhere or elsewhere,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:742-745
  pure def answers(c: Contract, request: int): Contract = ends(c, request)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-413
  pure def loses(c: Contract, request: int, refused: bool): Contract =
    { ...ends(c, request), dropped: c.dropped or not(refused) or request == 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-745
  pure def contractHolds(c: Contract): bool = not(c.twice or c.early or c.elsewhere or c.dropped)
}
