// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and two subscribers of a `Sink.asPublisher(fanout = true)` see.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309, stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246, stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:66-281, stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-186, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:153-300
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:43-285, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:67-111
// Differences: none.
//
// Every step runs until the graph rests. The buffers of the asynchronous boundaries in front of the stage
// take elements before the stage asks for them, so the sender sees the demand of these buffers. Element `n`
// is the n-th one that the sender gives.
module fanout_publisher_sink_contract {
  // The largest size of the buffer, which is also the one of the boundaries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:66
  pure val MAX_BUFFER = 2

  // `Flow.async` runs in an island of its own, so there is one boundary before it and one behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:308
  pure val BOUNDARIES = 2

  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_GIVEN = 6

  // fraktor-added: bound of the demand of one subscriber.
  pure val MAX_DEMAND = 4

  // fraktor-added: a subscriber that has not subscribed.
  pure val ABSENT: Seen = { phase: Absent, got: 0, last: 0 }

  // fraktor-added: the places of the two subscribers of the model. A new subscriber may take a place that is free again.
  type Who = First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  type Sender = Sending | Finished | Broke | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:23-44
  type Phase = Absent | Reading | GotCompletion | GotFailure | GotShutdown | GotTimeout | GotRefusal | Gone

  // `Draining` is `Completed` while a subscriber has not read everything. The others say with what a
  // publisher that has shut down answers.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:223-246
  type Publisher = Accepting | Draining | ClosedByCompletion | ClosedByFailure | ClosedByLeaving | ClosedByTimeout

  // fraktor-added: what a replay compares for one subscriber.
  type Seen = { phase: Phase, got: int, last: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:49-61
  type Cursor = { at: int, demand: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:96-109
  type State = {
    // fraktor-added: what a replay compares.
    sender: Sender, asked: bool, first: Seen, second: Seen,
    // The elements that the sender has given, that the stage has written, and that it still waits for.
    given: int, written: int, wanted: int,
    firstCursor: Cursor, secondCursor: Cursor,
    publisher: Publisher, warns: bool, everSubscribed: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ warns: bool })
    | Subscribe({ who: Who })
    | Request({ who: Who, elements: int })
    | RequestNothing({ who: Who })
    | Leave({ who: Who })
    | SenderGives
    | SenderFinishes
    | SenderFails
    | WaitLong

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:92-95
  pure def initial(warns: bool): State = {
    sender: Sending, asked: true, first: ABSENT, second: ABSENT,
    given: 0, written: 0, wanted: 0,
    firstCursor: { at: 0, demand: 0 }, secondCursor: { at: 0, demand: 0 },
    publisher: Accepting, warns: warns, everSubscribed: false,
  }

  // fraktor-added: swaps the two symmetric subscriber slots for rare deep-step helpers.
  pure def swap(s: State): State = {
    sender: s.sender,
    asked: s.asked,
    first: s.second,
    second: s.first,
    given: s.given,
    written: s.written,
    wanted: s.wanted,
    firstCursor: s.secondCursor,
    secondCursor: s.firstCursor,
    publisher: s.publisher,
    warns: s.warns,
    everSubscribed: s.everSubscribed,
  }

  // fraktor-added: the smaller of two numbers.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:100-101
  pure def hasReader(s: State): bool = s.first.phase == Reading or s.second.phase == Reading

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:145-165
  pure def oldest(s: State): int = {
    val wr = s.written
    val a = if (s.first.phase == Reading) s.firstCursor.at else wr
    val b = if (s.second.phase == Reading) s.secondCursor.at else wr
    if (a < b) a else b
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:162-166
  pure def highestDemand(s: State): int = {
    val a = if (s.first.phase == Reading) s.firstCursor.demand else 0
    val b = if (s.second.phase == Reading) s.secondCursor.demand else 0
    if (a > b) a else b
  }

  // Free slots left in the ring buffer behind `written`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:161-173
  pure def bufferRoom(written: int, oldestAt: int): int =
    MAX_BUFFER - (written - oldestAt)

  // Next upstream demand after a subscriber asks, receives, or leaves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:161-173
  pure def nextWanted(publisher: Publisher, wanted: int, hiDem: int, room: int): int =
    if (publisher != Accepting) wanted
    else if (hiDem <= wanted or room <= wanted) wanted
    else if (hiDem < room) hiDem
    else room

  // Whether a reading subscriber has received everything up to `written` and completes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  pure def doneReading(seen: Seen, at: int, demand: int, written: int): bool =
    seen.phase == Reading and at == written

  // Updates a reading subscriber's observation after moving its cursor from `oldAt` to `newAt`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:129-146
  pure def advanceSeen(seen: Seen, oldAt: int, newAt: int, completes: bool): Seen = {
    phase: if (completes) GotCompletion else Reading,
    got: seen.got + (newAt - oldAt),
    last: if (newAt > oldAt) newAt else seen.last,
  }

  // Phase seen by a subscriber joining `pub`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:235-252
  pure def joinPhase(pub: Publisher): Phase =
    if (pub == Accepting or pub == Draining) Reading
    else if (pub == ClosedByCompletion) GotCompletion
    else if (pub == ClosedByFailure) GotFailure
    else if (pub == ClosedByLeaving) GotShutdown
    else GotTimeout

  // Cursor start position for a live subscriber joining `s`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:235-252
  pure def joinStartAt(s: State): int = {
    val startAt = oldest(s)
    if (s.publisher == Draining) startAt else startAt
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:235-252
  pure def joinedFirst(s: State): State = {
    val pub = s.publisher
    val isLive = pub == Accepting or pub == Draining
    {
      sender: s.sender,
      asked: s.asked,
      first: { phase: joinPhase(pub), got: 0, last: 0 },
      second: s.second,
      given: s.given,
      written: s.written,
      wanted: s.wanted,
      firstCursor: if (isLive) { at: joinStartAt(s), demand: 0 } else s.firstCursor,
      secondCursor: s.secondCursor,
      publisher: pub,
      warns: s.warns,
      everSubscribed: if (pub == Accepting) true else s.everSubscribed,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:235-252
  pure def joinedSecond(s: State): State = {
    val pub = s.publisher
    val isLive = pub == Accepting or pub == Draining
    {
      sender: s.sender,
      asked: s.asked,
      first: s.first,
      second: { phase: joinPhase(pub), got: 0, last: 0 },
      given: s.given,
      written: s.written,
      wanted: s.wanted,
      firstCursor: s.firstCursor,
      secondCursor: if (isLive) { at: joinStartAt(s), demand: 0 } else s.secondCursor,
      publisher: pub,
      warns: s.warns,
      everSubscribed: if (pub == Accepting) true else s.everSubscribed,
    }
  }

  // Next state after `First` requests `elements` while the publisher is `Draining`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  pure def requestedDrainingFirst(s: State, elements: int): State = {
    val wr = s.written
    val fc = s.firstCursor
    val fEnd = fc.at + fc.demand + elements
    val fAt = if (fEnd < wr) fEnd else wr
    val fDem = if (fEnd > wr) fEnd - wr else 0
    val fDone = fAt == wr
    {
      sender: s.sender,
      asked: false,
      first: advanceSeen(s.first, fc.at, fAt, fDone),
      second: s.second,
      given: s.given,
      written: wr,
      wanted: s.wanted,
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: s.secondCursor,
      publisher: if (fDone and s.second.phase != Reading) ClosedByLeaving else Draining,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after `First` requests `elements` when no element waits in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-173
  pure def requestedNoDrainFirst(s: State, elements: int): State = {
    val wr = s.written
    val fc = s.firstCursor
    val sc = s.secondCursor
    val sReads = s.second.phase == Reading
    val fEnd = fc.at + fc.demand + elements
    val fAt = if (fEnd < wr) fEnd else wr
    val fDem = if (fEnd > wr) fEnd - wr else 0
    val oldestAt = if (sReads and sc.at < fAt) sc.at else fAt
    val hiDem = if (sReads and sc.demand > fDem) sc.demand else fDem
    {
      sender: s.sender,
      asked: s.sender == Sending,
      first: advanceSeen(s.first, fc.at, fAt, false),
      second: s.second,
      given: s.given,
      written: wr,
      wanted: nextWanted(Accepting, s.wanted, hiDem, bufferRoom(wr, oldestAt)),
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: sc,
      publisher: Accepting,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after `Second` requests `elements` when no element waits in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-173
  pure def requestedNoDrainSecond(s: State, elements: int): State = {
    val wr = s.written
    val fc = s.firstCursor
    val sc = s.secondCursor
    val fReads = s.first.phase == Reading
    val sEnd = sc.at + sc.demand + elements
    val sAt = if (sEnd < wr) sEnd else wr
    val sDem = if (sEnd > wr) sEnd - wr else 0
    val oldestAt = if (fReads and fc.at < sAt) fc.at else sAt
    val hiDem = if (fReads and fc.demand > sDem) fc.demand else sDem
    {
      sender: s.sender,
      asked: s.sender == Sending,
      first: s.first,
      second: advanceSeen(s.second, sc.at, sAt, false),
      given: s.given,
      written: wr,
      wanted: nextWanted(Accepting, s.wanted, hiDem, bufferRoom(wr, oldestAt)),
      firstCursor: fc,
      secondCursor: { at: sAt, demand: sDem },
      publisher: Accepting,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after `First` requests `elements` alone with elements waiting in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-221
  pure def requestedDrainFirstAlone(s: State, elements: int): State = {
    val snd = s.sender
    val gv = s.given
    val wr = s.written
    val wtd = s.wanted
    val f = s.first
    val fc = s.firstCursor
    val fEnd = fc.at + fc.demand + elements
    val fAt0 = if (fEnd < wr) fEnd else wr
    val fDem0 = if (fEnd > wr) fEnd - wr else 0
    val avail = gv - wr
    val room0 = bufferRoom(wr, fAt0)
    val target = if (wtd > fDem0) wtd else fDem0
    val wantDrain = if (wtd == 0 and (fDem0 <= 0 or room0 <= 0)) 0 else target
    val drain = if (avail < wantDrain) avail else wantDrain
    val w2 = wr + drain
    val fAt = if (fEnd < w2) fEnd else w2
    val fDem = if (fEnd > w2) fEnd - w2 else 0
    val fullDrain = drain > 0 and w2 == gv
    val finishes = fullDrain and snd == Finished
    val fDone = finishes and doneReading(f, fAt, fDem, w2)
    val baseWanted = if (wtd > drain) wtd - drain else 0
    {
      sender: snd,
      asked: snd == Sending and gv - w2 < BOUNDARIES * MAX_BUFFER,
      first: advanceSeen(f, fc.at, fAt, fDone),
      second: s.second,
      given: gv,
      written: w2,
      wanted: if (drain > 0 and not(fullDrain)) 0
        else nextWanted(Accepting, baseWanted, fDem, bufferRoom(w2, fAt)),
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: s.secondCursor,
      publisher: if (not(finishes)) Accepting else if (not(fDone)) Draining else ClosedByCompletion,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after `First` requests `elements` while `Second` also reads and elements wait in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-221
  pure def requestedDrainFirstBoth(s: State, elements: int): State = {
    val snd = s.sender
    val gv = s.given
    val wr = s.written
    val wtd = s.wanted
    val f = s.first
    val sec = s.second
    val fc = s.firstCursor
    val sc = s.secondCursor
    val fEnd = fc.at + fc.demand + elements
    val sEnd = sc.at + sc.demand
    val fAt0 = if (fEnd < wr) fEnd else wr
    val fDem0 = if (fEnd > wr) fEnd - wr else 0
    val oldest0 = if (sc.at < fAt0) sc.at else fAt0
    val hiDem0 = if (sc.demand > fDem0) sc.demand else fDem0
    val avail = gv - wr
    val endOldest = if (sEnd < fEnd) sEnd else fEnd
    val room0 = bufferRoom(wr, oldest0)
    val roomLimit = MAX_BUFFER + endOldest - wr
    val cap = if (hiDem0 < roomLimit) hiDem0 else roomLimit
    val target = if (wtd > cap) wtd else cap
    val wantDrain = if (wtd == 0 and (hiDem0 <= 0 or room0 <= 0)) 0 else if (target > 0) target else 0
    val drain = if (avail < wantDrain) avail else wantDrain
    val w2 = wr + drain
    val fAt = if (fEnd < w2) fEnd else w2
    val fDem = if (fEnd > w2) fEnd - w2 else 0
    val sAt = if (drain == 0) sc.at else if (sEnd < w2) sEnd else w2
    val sDem = if (drain == 0) sc.demand else if (sEnd > w2) sEnd - w2 else 0
    val fullDrain = drain > 0 and w2 == gv
    val finishes = fullDrain and snd == Finished
    val fDone = finishes and doneReading(f, fAt, fDem, w2)
    val sDone = finishes and doneReading(sec, sAt, sDem, w2)
    val oldest2 = if (sAt < fAt) sAt else fAt
    val hiDem2 = if (sDem > fDem) sDem else fDem
    val baseWanted = if (wtd > drain) wtd - drain else 0
    {
      sender: snd,
      asked: snd == Sending and gv - w2 < BOUNDARIES * MAX_BUFFER,
      first: advanceSeen(f, fc.at, fAt, fDone),
      second: if (drain > 0) advanceSeen(sec, sc.at, sAt, sDone) else sec,
      given: gv,
      written: w2,
      wanted: if (drain > 0 and not(fullDrain)) 0
        else nextWanted(Accepting, baseWanted, hiDem2, bufferRoom(w2, oldest2)),
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: if (drain > 0) { at: sAt, demand: sDem } else sc,
      publisher: if (not(finishes)) Accepting
        else if (not(fDone) or not(sDone)) Draining
        else ClosedByCompletion,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Upstream demand raised when a subscriber leaves and the other subscriber still reads.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def wantedAfterLeave(publisher: Publisher, wanted: int, written: int, otherCursor: Cursor): int =
    nextWanted(publisher, wanted, otherCursor.demand, bufferRoom(written, otherCursor.at))

  // Whether leaving cancels the sender because the last reader has left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def shouldCancelOnLeave(closes: bool, snd: Sender): bool =
    closes and snd == Sending

  // Next state after `First` leaves with `phase` when no buffered elements can drain.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def leftNoDrainFirst(s: State, phase: Phase): State = {
    val pub = s.publisher
    val snd = s.sender
    val f = s.first
    val closes = s.second.phase != Reading
    val cancels = shouldCancelOnLeave(closes, snd)
    {
      sender: if (cancels) Cancelled else snd,
      asked: if (closes) (if (cancels) false else s.asked)
        else (snd == Sending and s.given - s.written < BOUNDARIES * MAX_BUFFER),
      first: { phase: phase, got: f.got, last: f.last },
      second: s.second,
      given: s.given,
      written: s.written,
      wanted: if (closes) s.wanted else wantedAfterLeave(pub, s.wanted, s.written, s.secondCursor),
      firstCursor: s.firstCursor,
      secondCursor: s.secondCursor,
      publisher: if (closes) ClosedByLeaving else pub,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after `Second` leaves with `phase` when no buffered elements can drain.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def leftNoDrainSecond(s: State, phase: Phase): State = {
    val pub = s.publisher
    val snd = s.sender
    val sec = s.second
    val closes = s.first.phase != Reading
    val cancels = shouldCancelOnLeave(closes, snd)
    {
      sender: if (cancels) Cancelled else snd,
      asked: if (closes) (if (cancels) false else s.asked)
        else (snd == Sending and s.given - s.written < BOUNDARIES * MAX_BUFFER),
      first: s.first,
      second: { phase: phase, got: sec.got, last: sec.last },
      given: s.given,
      written: s.written,
      wanted: if (closes) s.wanted else wantedAfterLeave(pub, s.wanted, s.written, s.firstCursor),
      firstCursor: s.firstCursor,
      secondCursor: s.secondCursor,
      publisher: if (closes) ClosedByLeaving else pub,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after `First` leaves with `phase` while `Second` reads and elements wait in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def leftDrainFirst(s: State, phase: Phase): State = {
    val snd = s.sender
    val gv = s.given
    val wr = s.written
    val wtd = s.wanted
    val f = s.first
    val sec = s.second
    val sc = s.secondCursor
    val otherEnd = sc.at + sc.demand
    val w1 = wantedAfterLeave(Accepting, wtd, wr, sc)
    val avail = gv - wr
    val target = if (wtd > sc.demand) wtd else sc.demand
    val drain = if (w1 == 0) 0 else if (avail < target) avail else target
    val w2 = wr + drain
    val otherAt = if (drain == 0) sc.at else if (otherEnd < w2) otherEnd else w2
    val otherDem = if (drain == 0) sc.demand else if (otherEnd > w2) otherEnd - w2 else 0
    val fullDrain = drain > 0 and w2 == gv
    val finishes = fullDrain and snd == Finished
    val otherDone = finishes and doneReading(sec, otherAt, otherDem, w2)
    val baseWanted = if (wtd > drain) wtd - drain else 0
    {
      sender: snd,
      asked: snd == Sending and gv - w2 < BOUNDARIES * MAX_BUFFER,
      first: { phase: phase, got: f.got, last: f.last },
      second: if (drain > 0) advanceSeen(sec, sc.at, otherAt, otherDone) else sec,
      given: gv,
      written: w2,
      wanted: if (drain == 0) w1
        else if (fullDrain) nextWanted(Accepting, baseWanted, otherDem, bufferRoom(w2, otherAt))
        else 0,
      firstCursor: s.firstCursor,
      secondCursor: if (drain > 0) { at: otherAt, demand: otherDem } else sc,
      publisher: if (not(finishes)) Accepting
        else if (otherDone) ClosedByCompletion
        else Draining,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after the sender emits one element into the boundary without the stage pulling it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  pure def givenBuffered(s: State): State = {
    val gv1 = s.given + 1
    {
      sender: s.sender,
      asked: gv1 - s.written < BOUNDARIES * MAX_BUFFER,
      first: s.first,
      second: s.second,
      given: gv1,
      written: s.written,
      wanted: s.wanted,
      firstCursor: s.firstCursor,
      secondCursor: s.secondCursor,
      publisher: s.publisher,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Next state after the sender emits one element that the stage writes immediately.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  pure def givenDelivered(s: State): State = {
    val gv1 = s.given + 1
    val w2 = s.written + 1
    val f = s.first
    val sec = s.second
    val fc = s.firstCursor
    val sc = s.secondCursor
    val fReads = f.phase == Reading
    val sReads = sec.phase == Reading
    val fGets = fReads and fc.demand > 0
    val sGets = sReads and sc.demand > 0
    val fAt = if (fGets) fc.at + 1 else fc.at
    val sAt = if (sGets) sc.at + 1 else sc.at
    val fDem = if (fGets) fc.demand - 1 else fc.demand
    val sDem = if (sGets) sc.demand - 1 else sc.demand
    val fOld = if (fReads) fAt else w2
    val sOld = if (sReads) sAt else w2
    val oldestAt = if (fOld < sOld) fOld else sOld
    val fHi = if (fReads) fDem else 0
    val sHi = if (sReads) sDem else 0
    val hiDem = if (fHi > sHi) fHi else sHi
    {
      sender: s.sender,
      asked: gv1 - w2 < BOUNDARIES * MAX_BUFFER,
      first: if (fGets) { phase: f.phase, got: f.got + 1, last: fAt } else f,
      second: if (sGets) { phase: sec.phase, got: sec.got + 1, last: sAt } else sec,
      given: gv1,
      written: w2,
      wanted: nextWanted(Accepting, s.wanted - 1, hiDem, bufferRoom(w2, oldestAt)),
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: { at: sAt, demand: sDem },
      publisher: Accepting,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // The boundary passes the completion on once it is empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  pure def finishedAndRested(s: State): State = {
    val pub = s.publisher
    val gv = s.given
    val wr = s.written
    val f = s.first
    val sec = s.second
    val fc = s.firstCursor
    val sc = s.secondCursor
    val ready = pub == Accepting and gv == wr
    val fDone = ready and doneReading(f, fc.at, fc.demand, wr)
    val sDone = ready and doneReading(sec, sc.at, sc.demand, wr)
    val hasLeft = (f.phase == Reading and not(fDone)) or (sec.phase == Reading and not(sDone))
    {
      sender: Finished,
      asked: false,
      first: if (fDone) { phase: GotCompletion, got: f.got, last: f.last } else f,
      second: if (sDone) { phase: GotCompletion, got: sec.got, last: sec.last } else sec,
      given: gv,
      written: wr,
      wanted: s.wanted,
      firstCursor: fc,
      secondCursor: sc,
      publisher: if (not(ready)) pub else if (hasLeft) Draining else ClosedByCompletion,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:226-230
  pure def failedSeen(seen: Seen): Seen =
    if (seen.phase == Reading) { phase: GotFailure, got: seen.got, last: seen.last } else seen

  // A failure passes the elements that wait in the boundaries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:146-151
  pure def failedAndRested(s: State): State = {
    val pub = s.publisher
    val active = pub == Accepting
    {
      sender: Broke,
      asked: false,
      first: if (active) failedSeen(s.first) else s.first,
      second: if (active) failedSeen(s.second) else s.second,
      given: s.given,
      written: s.written,
      wanted: s.wanted,
      firstCursor: s.firstCursor,
      secondCursor: s.secondCursor,
      publisher: if (active) ClosedByFailure else pub,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Whether the subscription timeout cancels the unused publisher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:97-113
  pure def canTimeOut(s: State): bool =
    s.publisher == Accepting and not(s.everSubscribed) and not(s.warns)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:97-113
  pure def timedOutNow(s: State): State = {
    val snd = s.sender
    {
      sender: if (snd == Sending) Cancelled else snd,
      asked: if (snd == Sending) false else s.asked,
      first: s.first,
      second: s.second,
      given: s.given,
      written: s.written,
      wanted: s.wanted,
      firstCursor: s.firstCursor,
      secondCursor: s.secondCursor,
      publisher: ClosedByTimeout,
      warns: s.warns,
      everSubscribed: s.everSubscribed,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:97-113
  pure def timedOut(s: State): State =
    if (canTimeOut(s)) timedOutNow(s) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309
  action begin(warns: bool): bool = all { state' = initial(warns), lastAction' = Begin({ warns: warns }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309
  action init: bool = {
    nondet warns = Set(true, false).oneOf()
    begin(warns)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:199-210
  action subscribeFirstStep: bool = all {
    state.first.phase != Reading,
    state.publisher == Accepting or state.publisher == Draining or state.first.phase == Absent,
    state' = joinedFirst(state), lastAction' = Subscribe({ who: First }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:199-210
  action subscribeSecondStep: bool = all {
    state.first.phase != Absent,
    state.second.phase != Reading,
    state.publisher == Accepting or state.publisher == Draining or state.second.phase == Absent,
    state' = joinedSecond(state), lastAction' = Subscribe({ who: Second }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:199-210
  action subscribe(who: Who): bool = all {
    (if (who == First) state.first.phase else state.second.phase) != Reading,
    state' = if (who == First) joinedFirst(state) else joinedSecond(state),
    lastAction' = Subscribe({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestNoDrainFirst: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.first.phase == Reading,
      state.publisher == Accepting,
      state.given == state.written,
      state.firstCursor.demand + elements <= MAX_DEMAND,
      state' = requestedNoDrainFirst(state, elements),
      lastAction' = Request({ who: First, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestNoDrainSecond: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.second.phase == Reading,
      state.publisher == Accepting,
      state.given == state.written,
      state.secondCursor.demand + elements <= MAX_DEMAND,
      state' = requestedNoDrainSecond(state, elements),
      lastAction' = Request({ who: Second, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestDrainFirstAlone: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.first.phase == Reading,
      state.second.phase != Reading,
      state.publisher == Accepting,
      state.given > state.written,
      state.firstCursor.demand + elements <= MAX_DEMAND,
      state' = requestedDrainFirstAlone(state, elements),
      lastAction' = Request({ who: First, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestDrainFirstBoth: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.first.phase == Reading,
      state.second.phase == Reading,
      state.publisher == Accepting,
      state.given > state.written,
      state.firstCursor.demand + elements <= MAX_DEMAND,
      state' = requestedDrainFirstBoth(state, elements),
      lastAction' = Request({ who: First, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestDrainSecond: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.second.phase == Reading,
      state.publisher == Accepting,
      state.given > state.written,
      state.secondCursor.demand + elements <= MAX_DEMAND,
      state' = if (state.first.phase == Reading)
        swap(requestedDrainFirstBoth(swap(state), elements))
      else swap(requestedDrainFirstAlone(swap(state), elements)),
      lastAction' = Request({ who: Second, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestDrainingFirst: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.first.phase == Reading,
      state.publisher == Draining,
      state.firstCursor.demand + elements <= MAX_DEMAND,
      state' = requestedDrainingFirst(state, elements),
      lastAction' = Request({ who: First, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action requestDrainingSecond: bool = {
    nondet elements = Set(1, 3).oneOf()
    all {
      state.second.phase == Reading,
      state.publisher == Draining,
      state.secondCursor.demand + elements <= MAX_DEMAND,
      state' = swap(requestedDrainingFirst(swap(state), elements)),
      lastAction' = Request({ who: Second, elements: elements }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action request(who: Who, elements: int): bool = all {
    (if (who == First) state.first.phase else state.second.phase) == Reading,
    (if (who == First) state.firstCursor.demand else state.secondCursor.demand) + elements <= MAX_DEMAND,
    state' = if (who == First) (
      if (state.publisher == Draining) requestedDrainingFirst(state, elements)
      else if (state.publisher == Accepting and state.given > state.written) (
        if (state.second.phase == Reading) requestedDrainFirstBoth(state, elements)
        else requestedDrainFirstAlone(state, elements)
      )
      else requestedNoDrainFirst(state, elements)
    ) else (
      if (state.publisher == Draining) swap(requestedDrainingFirst(swap(state), elements))
      else if (state.publisher == Accepting and state.given > state.written) (
        if (state.first.phase == Reading) swap(requestedDrainFirstBoth(swap(state), elements))
        else swap(requestedDrainFirstAlone(swap(state), elements))
      )
      else requestedNoDrainSecond(state, elements)
    ),
    lastAction' = Request({ who: who, elements: elements }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leaveNoDrainFirst: bool = all {
    state.first.phase == Reading,
    state.second.phase != Reading or state.publisher != Accepting or state.given == state.written,
    state' = leftNoDrainFirst(state, Gone), lastAction' = Leave({ who: First }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leaveNoDrainSecond: bool = all {
    state.second.phase == Reading,
    state.first.phase != Reading or state.publisher != Accepting or state.given == state.written,
    state' = leftNoDrainSecond(state, Gone), lastAction' = Leave({ who: Second }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leaveDrainFirst: bool = all {
    state.first.phase == Reading,
    state.second.phase == Reading,
    state.publisher == Accepting,
    state.given > state.written,
    state' = leftDrainFirst(state, Gone), lastAction' = Leave({ who: First }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leaveDrainSecond: bool = all {
    state.second.phase == Reading,
    state.first.phase == Reading,
    state.publisher == Accepting,
    state.given > state.written,
    state' = swap(leftDrainFirst(swap(state), Gone)), lastAction' = Leave({ who: Second }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:118-120
  action requestNothing(who: Who): bool = all {
    (if (who == First) state.first.phase else state.second.phase) == Reading,
    state' = if (who == First) (
      if (state.second.phase == Reading and state.publisher == Accepting and state.given > state.written)
        leftDrainFirst(state, GotRefusal)
      else leftNoDrainFirst(state, GotRefusal)
    ) else (
      if (state.first.phase == Reading and state.publisher == Accepting and state.given > state.written)
        swap(leftDrainFirst(swap(state), GotRefusal))
      else leftNoDrainSecond(state, GotRefusal)
    ),
    lastAction' = RequestNothing({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leave(who: Who): bool = all {
    (if (who == First) state.first.phase else state.second.phase) == Reading,
    state' = if (who == First) (
      if (state.second.phase == Reading and state.publisher == Accepting and state.given > state.written)
        leftDrainFirst(state, Gone)
      else leftNoDrainFirst(state, Gone)
    ) else (
      if (state.first.phase == Reading and state.publisher == Accepting and state.given > state.written)
        swap(leftDrainFirst(swap(state), Gone))
      else leftNoDrainSecond(state, Gone)
    ),
    lastAction' = Leave({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:135-141
  action senderBuffers: bool = all {
    state.asked, state.given < MAX_GIVEN,
    state.publisher != Accepting or state.wanted == 0,
    state' = givenBuffered(state), lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:135-141
  action senderDelivers: bool = all {
    state.asked, state.given < MAX_GIVEN,
    state.publisher == Accepting, state.wanted > 0,
    state' = givenDelivered(state), lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:135-141
  action senderGives: bool = all {
    state.asked, state.given < MAX_GIVEN,
    state' = if (state.publisher == Accepting and state.wanted > 0) givenDelivered(state) else givenBuffered(state),
    lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:143-144
  action senderFinishes: bool = all {
    state.sender == Sending,
    state' = finishedAndRested(state), lastAction' = SenderFinishes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:146-151
  action senderFails: bool = all {
    state.sender == Sending,
    state' = failedAndRested(state), lastAction' = SenderFails,
  }

  // The clock passes the subscription timeout.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:92-113
  action waitLongStep: bool = all {
    canTimeOut(state),
    state' = timedOutNow(state), lastAction' = WaitLong,
  }

  // The clock passes the subscription timeout.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:92-113
  action waitLong: bool = all { state' = timedOut(state), lastAction' = WaitLong }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    subscribeFirstStep,
    subscribeSecondStep,
    requestNoDrainFirst,
    requestNoDrainSecond,
    requestDrainFirstAlone,
    requestDrainFirstBoth,
    requestDrainSecond,
    requestDrainingFirst,
    requestDrainingSecond,
    leaveNoDrainFirst,
    leaveNoDrainSecond,
    leaveDrainFirst,
    leaveDrainSecond,
    senderBuffers,
    senderDelivers,
    senderFinishes,
    senderFails,
    waitLongStep,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  val theFastestIsNotTooFarAhead: bool = state.written - oldest(state) <= MAX_BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  val aSubscriberMissesNothing: bool = and {
    state.first.phase == Reading implies (state.first.got > 0 implies state.first.last == state.firstCursor.at),
    state.second.phase == Reading implies (state.second.got > 0 implies state.second.last == state.secondCursor.at),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  val aDemandIsServedAtOnce: bool = and {
    state.first.phase == Reading implies (state.firstCursor.demand == 0 or state.firstCursor.at == state.written),
    state.second.phase == Reading implies (state.secondCursor.demand == 0 or state.secondCursor.at == state.written),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:161-173
  val theStageWantsWhatIsMissing: bool = and {
    state.wanted >= 0,
    state.publisher == Accepting implies
      state.wanted >= least(highestDemand(state), MAX_BUFFER - (state.written - oldest(state))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:161-173
  val theBufferHasRoomForWhatIsWanted: bool =
    state.publisher == Accepting implies state.wanted + state.written - oldest(state) <= MAX_BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  val aCompletedSubscriberHasEverything: bool = and {
    (state.first.phase == GotCompletion and state.first.got > 0) implies state.first.last == state.given,
    (state.second.phase == GotCompletion and state.second.got > 0) implies state.second.last == state.given,
    state.publisher == Draining implies (state.written == state.given and hasReader(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  val theLastToLeaveCancelsTheSender: bool = and {
    state.sender == Cancelled implies
      ((state.publisher == ClosedByLeaving or state.publisher == ClosedByTimeout) and not(hasReader(state))),
    (state.publisher == ClosedByLeaving or state.publisher == ClosedByTimeout) implies state.sender != Sending,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  val whoStaysToTheEndHasSomethingToRead: bool = state.publisher == Draining implies and {
    state.first.phase == Reading implies state.firstCursor.at < state.written,
    state.second.phase == Reading implies state.secondCursor.at < state.written,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:146-151
  val aFailureReachesEverySubscriber: bool = and {
    state.publisher == ClosedByFailure implies not(hasReader(state)),
    (state.sender == Broke) == (state.publisher == ClosedByFailure),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:97-113
  val onlyAnUnusedPublisherTimesOut: bool =
    state.publisher == ClosedByTimeout implies (not(state.everSubscribed) and not(state.warns))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246
  val invariant: bool = and {
    theFastestIsNotTooFarAhead,
    aSubscriberMissesNothing,
    aDemandIsServedAtOnce,
    theStageWantsWhatIsMissing,
    theBufferHasRoomForWhatIsWanted,
    aCompletedSubscriberHasEverything,
    theLastToLeaveCancelsTheSender,
    whoStaysToTheEndHasSomethingToRead,
    aFailureReachesEverySubscriber,
    onlyAnUnusedPublisherTimesOut,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:79-95
  run everySubscriberGetsTheElementTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(First, 1)).then(senderGives)
    .expect(state.first.got == 1 and state.second.got == 0 and invariant)
    .then(senderFinishes).expect(state.first.phase == GotCompletion and state.second.phase == Reading and invariant)
    .then(request(Second, 3)).expect(state.second.last == 1 and state.second.phase == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:97-110
  run aSubscriberThatLeftGetsNothingTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(Second, 1)).then(leave(Second))
    .then(senderGives).expect(state.second.got == 0 and state.written == 1 and invariant)
    .then(senderFinishes).expect(state.first.phase == Reading and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:67-77
  run anElementWaitsForTheRequestTest = begin(false)
    .then(subscribe(First)).then(senderGives).then(senderFinishes)
    .expect(state.first.got == 0 and state.publisher == Accepting and invariant)
    .then(request(First, 1)).expect(state.first.got == 1 and state.first.phase == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:156-187
  run theSlowestHoldsTheFastestBackTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(First, 3))
    .then(senderGives).then(senderGives).then(senderGives)
    .expect(state.first.got == 2 and state.second.got == 0 and invariant)
    .then(request(Second, 1)).expect(state.first.got == 3 and state.second.last == 1 and invariant)
    .then(request(First, 1)).then(senderGives).expect(state.first.got == 3 and invariant)
    .then(leave(Second)).expect(state.first.got == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:156-187
  run aSubscriberJoinsAtTheOldestElementTest = begin(false)
    .then(subscribe(First)).then(request(First, 3)).then(senderGives).then(senderGives)
    .then(subscribe(Second)).then(senderGives).then(request(Second, 1))
    .expect(state.first.got == 3 and state.second.last == 3 and state.second.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:82-90
  run aDrainedPublisherShutsDownNormallyTest = begin(false)
    .then(subscribe(First)).then(senderGives).then(request(First, 1)).then(senderFinishes)
    .expect(state.first.phase == GotCompletion and state.publisher == ClosedByCompletion and invariant)
    .then(subscribe(Second)).expect(state.second.phase == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:235-252
  run aSubscriberJoinsTheRestTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(First, 1)).then(senderGives).then(senderFinishes)
    .expect(state.publisher == Draining and invariant)
    .then(subscribe(First)).then(request(First, 1))
    .expect(state.first.last == 1 and state.first.phase == GotCompletion and state.second.phase == Reading and invariant)
    .then(leave(Second)).expect(state.publisher == ClosedByLeaving and state.sender == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:218-230
  run theLastToLeaveCancelsTest = begin(false)
    .then(subscribe(First)).then(request(First, 1)).then(senderGives).then(leave(First))
    .expect(state.sender == Cancelled and invariant)
    .then(subscribe(Second)).expect(state.second.phase == GotShutdown and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:45-73
  run aFailureReachesEveryoneTest = begin(false)
    .then(subscribe(First)).then(senderGives).then(senderFails)
    .expect(state.first.phase == GotFailure and state.first.got == 0 and invariant)
    .then(subscribe(Second)).expect(state.second.phase == GotFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:118-120
  run aRequestOfNothingEndsOnlyItsSubscriberTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(Second, 1)).then(requestNothing(First))
    .expect(state.first.phase == GotRefusal and state.sender == Sending and invariant)
    .then(senderGives).expect(state.second.got == 1 and invariant)
    .then(requestNothing(Second)).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:232-245
  run anUnusedPublisherTimesOutTest = begin(false)
    .then(waitLong).expect(state.sender == Cancelled and invariant)
    .then(subscribe(First)).expect(state.first.phase == GotTimeout and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:247-265
  run aWarningKeepsThePublisherTest = begin(true)
    .then(waitLong).then(subscribe(First)).then(request(First, 1)).then(senderGives)
    .expect(state.first.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:129-133
  run aUsedPublisherDoesNotTimeOutTest = begin(false)
    .then(subscribe(First)).then(waitLong).then(request(First, 1)).then(senderGives)
    .expect(state.first.got == 1 and state.sender == Sending and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:75-80
  run anEmptyPublisherCompletesTest = begin(false)
    .then(senderFinishes).then(subscribe(First)).then(subscribe(Second))
    .expect(state.first.phase == GotCompletion and state.second.phase == GotCompletion and invariant)
}
