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

  // fraktor-added: the smaller of two numbers.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // fraktor-added: the larger of two numbers.
  pure def most(a: int, b: int): int = if (a > b) a else b

  // fraktor-added: what one subscriber has seen.
  pure def seenBy(s: State, who: Who): Seen = match who { | First => s.first | Second => s.second }

  // fraktor-added: the cursor of one subscriber.
  pure def cursorOf(s: State, who: Who): Cursor = match who { | First => s.firstCursor | Second => s.secondCursor }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:100-101
  pure def reads(s: State, who: Who): bool = seenBy(s, who).phase == Reading

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:100-101
  pure def hasReader(s: State): bool = reads(s, First) or reads(s, Second)

  // fraktor-added: a predicate that holds for both subscribers.
  pure def ofBoth(s: State, holds: (Seen, Cursor) => bool): bool =
    holds(s.first, s.firstCursor) and holds(s.second, s.secondCursor)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:145-165
  pure def oldest(s: State): int =
    least(if (reads(s, First)) s.firstCursor.at else s.written, if (reads(s, Second)) s.secondCursor.at else s.written)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:162-166
  pure def highestDemand(s: State): int =
    most(if (reads(s, First)) s.firstCursor.demand else 0, if (reads(s, Second)) s.secondCursor.demand else 0)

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

  // Updates one subscriber's observation after moving its cursor to `newAt`, optionally completing it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:129-146
  pure def seenAt(seen: Seen, oldAt: int, newAt: int, completes: bool): Seen =
    if (seen.phase != Reading) seen
    else {
      phase: if (completes) GotCompletion else Reading,
      got: seen.got + (newAt - oldAt),
      last: if (newAt > oldAt) newAt else seen.last,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def senderCancelled(s: State): State = if (s.sender == Sending) { ...s, sender: Cancelled, asked: false } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:235-252
  pure def joined(s: State, who: Who): State = {
    val startAt = oldest(s)
    val nextPhase = match s.publisher {
      | Accepting => Reading
      | Draining => Reading
      | ClosedByCompletion => GotCompletion
      | ClosedByFailure => GotFailure
      | ClosedByLeaving => GotShutdown
      | ClosedByTimeout => GotTimeout
    }
    val joinedSeen = { ...ABSENT, phase: nextPhase }
    val joinedCursor = {
      at: match s.publisher { | Draining => startAt | _ => startAt },
      demand: 0,
    }
    val isLive = s.publisher == Accepting or s.publisher == Draining
    {
      ...s,
      everSubscribed: if (s.publisher == Accepting) true else s.everSubscribed,
      first: if (who == First) joinedSeen else s.first,
      second: if (who == Second) joinedSeen else s.second,
      firstCursor: if (who == First and isLive) joinedCursor else s.firstCursor,
      secondCursor: if (who == Second and isLive) joinedCursor else s.secondCursor,
    }
  }

  // Next state after `who` requests `elements` and drains `w2 - s.written` elements, leaving more in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-199
  pure def applyPartialDrainRequest(s: State, who: Who, elements: int, w2: int): State = {
    val fReads = s.first.phase == Reading
    val sReads = s.second.phase == Reading
    val fEnd = s.firstCursor.at + s.firstCursor.demand + (if (who == First) elements else 0)
    val sEnd = s.secondCursor.at + s.secondCursor.demand + (if (who == Second) elements else 0)
    val fAt = if (not(fReads)) s.firstCursor.at else if (fEnd < w2) fEnd else w2
    val sAt = if (not(sReads)) s.secondCursor.at else if (sEnd < w2) sEnd else w2
    val fDem = if (not(fReads)) s.firstCursor.demand else if (fEnd > w2) fEnd - w2 else 0
    val sDem = if (not(sReads)) s.secondCursor.demand else if (sEnd > w2) sEnd - w2 else 0
    {
      ...s,
      written: w2,
      wanted: 0,
      first: seenAt(s.first, s.firstCursor.at, fAt, false),
      second: seenAt(s.second, s.secondCursor.at, sAt, false),
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: { at: sAt, demand: sDem },
      asked: s.sender == Sending and s.given - w2 < BOUNDARIES * MAX_BUFFER,
    }
  }

  // Next state after `who` requests `elements` and drains every element waiting in the boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-221
  pure def applyFullDrainRequest(s: State, who: Who, elements: int): State = {
    val w2 = s.given
    val fReads = s.first.phase == Reading
    val sReads = s.second.phase == Reading
    val fEnd = s.firstCursor.at + s.firstCursor.demand + (if (who == First) elements else 0)
    val sEnd = s.secondCursor.at + s.secondCursor.demand + (if (who == Second) elements else 0)
    val fAt = if (not(fReads)) s.firstCursor.at else if (fEnd < w2) fEnd else w2
    val sAt = if (not(sReads)) s.secondCursor.at else if (sEnd < w2) sEnd else w2
    val fDem = if (not(fReads)) s.firstCursor.demand else if (fEnd > w2) fEnd - w2 else 0
    val sDem = if (not(sReads)) s.secondCursor.demand else if (sEnd > w2) sEnd - w2 else 0
    val finishes = s.sender == Finished
    val fDone = finishes and doneReading(s.first, fAt, fDem, w2)
    val sDone = finishes and doneReading(s.second, sAt, sDem, w2)
    val fOldest = if (fReads) fAt else w2
    val sOldest = if (sReads) sAt else w2
    val oldestAt = if (fOldest < sOldest) fOldest else sOldest
    val fHi = if (fReads) fDem else 0
    val sHi = if (sReads) sDem else 0
    val hiDem = if (fHi > sHi) fHi else sHi
    val baseWanted = if (s.wanted > s.given - s.written) s.wanted - (s.given - s.written) else 0
    {
      ...s,
      written: w2,
      wanted: nextWanted(Accepting, baseWanted, hiDem, bufferRoom(w2, oldestAt)),
      first: seenAt(s.first, s.firstCursor.at, fAt, fDone),
      second: seenAt(s.second, s.secondCursor.at, sAt, sDone),
      firstCursor: { at: fAt, demand: fDem },
      secondCursor: { at: sAt, demand: sDem },
      publisher: if (not(finishes)) Accepting
        else if ((fReads and not(fDone)) or (sReads and not(sDone))) Draining
        else ClosedByCompletion,
      asked: s.sender == Sending,
    }
  }

  // Next state after `who` requests `elements` while the publisher is `Draining`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  pure def applyDrainingRequest(s: State, who: Who, elements: int): State = {
    val end = if (who == First) s.firstCursor.at + s.firstCursor.demand + elements
      else s.secondCursor.at + s.secondCursor.demand + elements
    val newAt = if (end < s.written) end else s.written
    val newDem = if (end > s.written) end - s.written else 0
    val done = newAt == s.written
    val otherReads = if (who == First) s.second.phase == Reading else s.first.phase == Reading
    {
      ...s,
      first: if (who == First) seenAt(s.first, s.firstCursor.at, newAt, done) else s.first,
      second: if (who == Second) seenAt(s.second, s.secondCursor.at, newAt, done) else s.second,
      firstCursor: if (who == First) { at: newAt, demand: newDem } else s.firstCursor,
      secondCursor: if (who == Second) { at: newAt, demand: newDem } else s.secondCursor,
      publisher: if (done and not(otherReads)) ClosedByLeaving else Draining,
      asked: false,
    }
  }

  // Next state after `who` requests `elements` and the graph rests.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-221
  pure def requestedAndRested(s: State, who: Who, elements: int): State =
    if (s.publisher == Draining) applyDrainingRequest(s, who, elements)
    else {
      val otherReads = if (who == First) s.second.phase == Reading else s.first.phase == Reading
      val otherAt = if (who == First) s.secondCursor.at else s.firstCursor.at
      val otherDem = if (who == First) s.secondCursor.demand else s.firstCursor.demand
      val myEnd = if (who == First) s.firstCursor.at + s.firstCursor.demand + elements
        else s.secondCursor.at + s.secondCursor.demand + elements
      val myAt = if (myEnd < s.written) myEnd else s.written
      val myDem = if (myEnd > s.written) myEnd - s.written else 0
      val oldestAt = if (not(otherReads)) myAt else if (myAt < otherAt) myAt else otherAt
      val hiDem = if (not(otherReads)) myDem else if (myDem > otherDem) myDem else otherDem
      val room = bufferRoom(s.written, oldestAt)
      val avail = s.given - s.written
      val endOldest = if (not(otherReads)) myEnd else if (myEnd < otherAt + otherDem) myEnd else otherAt + otherDem
      val roomLimit = MAX_BUFFER + endOldest - s.written
      if (s.publisher != Accepting or avail <= 0 or (s.wanted == 0 and (hiDem <= 0 or room <= 0)))
        {
          ...s,
          wanted: nextWanted(s.publisher, s.wanted, hiDem, room),
          first: if (who == First) seenAt(s.first, s.firstCursor.at, myAt, false) else s.first,
          second: if (who == Second) seenAt(s.second, s.secondCursor.at, myAt, false) else s.second,
          firstCursor: if (who == First) { at: myAt, demand: myDem } else s.firstCursor,
          secondCursor: if (who == Second) { at: myAt, demand: myDem } else s.secondCursor,
          asked: s.sender == Sending and avail < BOUNDARIES * MAX_BUFFER,
        }
      else if (avail <= s.wanted or (avail <= hiDem and avail <= roomLimit))
        applyFullDrainRequest(s, who, elements)
      else if (s.wanted >= hiDem or s.wanted >= roomLimit)
        applyPartialDrainRequest(s, who, elements, s.written + s.wanted)
      else if (hiDem < roomLimit) {
        val fReads = s.first.phase == Reading
        val sReads = s.second.phase == Reading
        val fEnd = s.firstCursor.at + s.firstCursor.demand + (if (who == First) elements else 0)
        val sEnd = s.secondCursor.at + s.secondCursor.demand + (if (who == Second) elements else 0)
        val w2 = if (not(otherReads) or myDem > otherDem) myEnd else s.written + otherDem
        {
          ...s,
          written: w2,
          wanted: 0,
          first: if (fReads) seenAt(s.first, s.firstCursor.at, fEnd, false) else s.first,
          second: if (sReads) seenAt(s.second, s.secondCursor.at, sEnd, false) else s.second,
          firstCursor: if (fReads) { at: fEnd, demand: 0 } else s.firstCursor,
          secondCursor: if (sReads) { at: sEnd, demand: 0 } else s.secondCursor,
          asked: s.sender == Sending and s.given - w2 < BOUNDARIES * MAX_BUFFER,
        }
      }
      else {
        val fEnd = s.firstCursor.at + s.firstCursor.demand + (if (who == First) elements else 0)
        val sEnd = s.secondCursor.at + s.secondCursor.demand + (if (who == Second) elements else 0)
        if (fEnd <= sEnd) {
          val w2 = MAX_BUFFER + fEnd
          {
            ...s,
            written: w2,
            wanted: 0,
            first: seenAt(s.first, s.firstCursor.at, fEnd, false),
            second: seenAt(s.second, s.secondCursor.at, w2, false),
            firstCursor: { at: fEnd, demand: 0 },
            secondCursor: { at: w2, demand: sEnd - w2 },
            asked: s.sender == Sending and s.given - w2 < BOUNDARIES * MAX_BUFFER,
          }
        } else {
          val w2 = MAX_BUFFER + sEnd
          {
            ...s,
            written: w2,
            wanted: 0,
            first: seenAt(s.first, s.firstCursor.at, w2, false),
            second: seenAt(s.second, s.secondCursor.at, sEnd, false),
            firstCursor: { at: w2, demand: fEnd - w2 },
            secondCursor: { at: sEnd, demand: 0 },
            asked: s.sender == Sending and s.given - w2 < BOUNDARIES * MAX_BUFFER,
          }
        }
      }
    }

  // Upstream demand raised when `who` leaves and the other subscriber still reads.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def wantedAfterLeave(s: State, otherCursor: Cursor): int =
    nextWanted(s.publisher, s.wanted, otherCursor.demand, bufferRoom(s.written, otherCursor.at))

  // Next state after `who` leaves while the other subscriber stays and drains the whole boundary.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def applyFullDrainLeave(s: State, who: Who, phase: Phase): State = {
    val w2 = s.given
    val otherSeen = if (who == First) s.second else s.first
    val otherCursor = if (who == First) s.secondCursor else s.firstCursor
    val otherEnd = otherCursor.at + otherCursor.demand
    val otherAt = if (otherEnd < w2) otherEnd else w2
    val otherDem = if (otherEnd > w2) otherEnd - w2 else 0
    val finishes = s.sender == Finished
    val otherDone = finishes and doneReading(otherSeen, otherAt, otherDem, w2)
    val baseWanted = if (s.wanted > s.given - s.written) s.wanted - (s.given - s.written) else 0
    val leftSeen = { ...(if (who == First) s.first else s.second), phase: phase }
    val updatedOther = seenAt(otherSeen, otherCursor.at, otherAt, otherDone)
    {
      ...s,
      written: w2,
      wanted: nextWanted(Accepting, baseWanted, otherDem, bufferRoom(w2, otherAt)),
      first: if (who == First) leftSeen else updatedOther,
      second: if (who == Second) leftSeen else updatedOther,
      firstCursor: if (who == First) s.firstCursor else { at: otherAt, demand: otherDem },
      secondCursor: if (who == Second) s.secondCursor else { at: otherAt, demand: otherDem },
      publisher: if (not(finishes)) Accepting else if (otherDone) ClosedByCompletion else Draining,
      asked: s.sender == Sending,
    }
  }

  // Next state after `who` leaves with `phase` and the graph rests.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def leftAndRested(s: State, who: Who, phase: Phase): State = {
    val otherReads = if (who == First) s.second.phase == Reading else s.first.phase == Reading
    if (not(otherReads))
      senderCancelled({
        ...s,
        first: if (who == First) { ...s.first, phase: phase } else s.first,
        second: if (who == Second) { ...s.second, phase: phase } else s.second,
        publisher: ClosedByLeaving,
      })
    else {
      val otherSeen = if (who == First) s.second else s.first
      val otherCursor = if (who == First) s.secondCursor else s.firstCursor
      val w1 = wantedAfterLeave(s, otherCursor)
      val avail = s.given - s.written
      val leftSeen = { ...(if (who == First) s.first else s.second), phase: phase }
      if (s.publisher != Accepting or avail <= 0 or w1 == 0)
        {
          ...s,
          wanted: w1,
          first: if (who == First) leftSeen else s.first,
          second: if (who == Second) leftSeen else s.second,
          asked: s.sender == Sending and avail < BOUNDARIES * MAX_BUFFER,
        }
      else if (avail <= s.wanted or avail <= otherCursor.demand)
        applyFullDrainLeave(s, who, phase)
      else {
        val w2 = s.written + (if (s.wanted > otherCursor.demand) s.wanted else otherCursor.demand)
        val otherAt = otherCursor.at + otherCursor.demand
        val updatedOther = seenAt(otherSeen, otherCursor.at, otherAt, false)
        {
          ...s,
          written: w2,
          wanted: 0,
          first: if (who == First) leftSeen else updatedOther,
          second: if (who == Second) leftSeen else updatedOther,
          firstCursor: if (who == First) s.firstCursor else { at: otherAt, demand: 0 },
          secondCursor: if (who == Second) s.secondCursor else { at: otherAt, demand: 0 },
          asked: s.sender == Sending and s.given - w2 < BOUNDARIES * MAX_BUFFER,
        }
      }
    }
  }

  // Next state after the sender emits one element and the graph rests.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  pure def givenAndRested(s: State): State =
    if (s.publisher != Accepting or s.wanted == 0)
      { ...s, given: s.given + 1, asked: s.given + 1 - s.written < BOUNDARIES * MAX_BUFFER }
    else {
      val w2 = s.written + 1
      val fReads = s.first.phase == Reading
      val sReads = s.second.phase == Reading
      val fGets = fReads and s.firstCursor.demand > 0
      val sGets = sReads and s.secondCursor.demand > 0
      val fAt = if (fGets) s.firstCursor.at + 1 else s.firstCursor.at
      val sAt = if (sGets) s.secondCursor.at + 1 else s.secondCursor.at
      val fDem = if (fGets) s.firstCursor.demand - 1 else s.firstCursor.demand
      val sDem = if (sGets) s.secondCursor.demand - 1 else s.secondCursor.demand
      val fOldest = if (fReads) fAt else w2
      val sOldest = if (sReads) sAt else w2
      val oldestAt = if (fOldest < sOldest) fOldest else sOldest
      val fHi = if (fReads) fDem else 0
      val sHi = if (sReads) sDem else 0
      val hiDem = if (fHi > sHi) fHi else sHi
      {
        ...s,
        given: s.given + 1,
        written: w2,
        wanted: nextWanted(Accepting, s.wanted - 1, hiDem, bufferRoom(w2, oldestAt)),
        first: if (fGets) { ...s.first, got: s.first.got + 1, last: fAt } else s.first,
        second: if (sGets) { ...s.second, got: s.second.got + 1, last: sAt } else s.second,
        firstCursor: { at: fAt, demand: fDem },
        secondCursor: { at: sAt, demand: sDem },
        asked: s.given + 1 - w2 < BOUNDARIES * MAX_BUFFER,
      }
    }

  // The boundary passes the completion on once it is empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  pure def finishedAndRested(s: State): State =
    if (s.publisher != Accepting or s.given != s.written)
      { ...s, sender: Finished, asked: false }
    else {
      val fDone = doneReading(s.first, s.firstCursor.at, s.firstCursor.demand, s.written)
      val sDone = doneReading(s.second, s.secondCursor.at, s.secondCursor.demand, s.written)
      val fLeft = s.first.phase == Reading and not(fDone)
      val sLeft = s.second.phase == Reading and not(sDone)
      {
        ...s,
        sender: Finished,
        asked: false,
        first: if (fDone) { ...s.first, phase: GotCompletion } else s.first,
        second: if (sDone) { ...s.second, phase: GotCompletion } else s.second,
        publisher: if (fLeft or sLeft) Draining else ClosedByCompletion,
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:226-230
  pure def failedSeen(seen: Seen): Seen =
    if (seen.phase == Reading) { ...seen, phase: GotFailure } else seen

  // A failure passes the elements that wait in the boundaries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:146-151
  pure def failedAndRested(s: State): State =
    if (s.publisher == Accepting)
      { ...s, sender: Broke, asked: false, first: failedSeen(s.first), second: failedSeen(s.second), publisher: ClosedByFailure }
    else { ...s, sender: Broke, asked: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:97-113
  pure def timedOut(s: State): State =
    if (s.publisher == Accepting and not(s.everSubscribed) and not(s.warns))
      senderCancelled({ ...s, publisher: ClosedByTimeout })
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309
  action begin(warns: bool): bool = all { state' = initial(warns), lastAction' = Begin({ warns: warns }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309
  action init: bool = {
    nondet warns = Set(true, false).oneOf()
    begin(warns)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:199-210
  action subscribe(who: Who): bool = all {
    not(reads(state, who)),
    state' = joined(state, who), lastAction' = Subscribe({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action request(who: Who, elements: int): bool = all {
    reads(state, who), cursorOf(state, who).demand + elements <= MAX_DEMAND,
    state' = requestedAndRested(state, who, elements), lastAction' = Request({ who: who, elements: elements }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:118-120
  action requestNothing(who: Who): bool = all {
    reads(state, who),
    state' = leftAndRested(state, who, GotRefusal), lastAction' = RequestNothing({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leave(who: Who): bool = all {
    reads(state, who),
    state' = leftAndRested(state, who, Gone), lastAction' = Leave({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:135-141
  action senderGives: bool = all {
    state.asked, state.given < MAX_GIVEN,
    state' = givenAndRested(state), lastAction' = SenderGives,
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
  action waitLong: bool = all { state' = timedOut(state), lastAction' = WaitLong }

  // fraktor-added: a subscriber asks for one element or for more than the buffer holds.
  action requestSome(who: Who): bool = {
    nondet elements = Set(1, 3).oneOf()
    request(who, elements)
  }

  // fraktor-added: one of the subscribers acts.
  action subscriberActs: bool = {
    nondet who = Set(First, Second).oneOf()
    any { subscribe(who), requestSome(who), requestNothing(who), leave(who) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { subscriberActs, senderGives, senderFinishes, senderFails, waitLong }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  val theFastestIsNotTooFarAhead: bool = state.written - oldest(state) <= MAX_BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  val aSubscriberMissesNothing: bool =
    ofBoth(state, (seen, cursor) => seen.phase == Reading implies (seen.got > 0 implies seen.last == cursor.at))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  val aDemandIsServedAtOnce: bool = ofBoth(state, (seen, cursor) =>
    seen.phase == Reading implies (cursor.demand == 0 or cursor.at == state.written))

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
    ofBoth(state, (seen, _) => (seen.phase == GotCompletion and seen.got > 0) implies seen.last == state.given),
    state.publisher == Draining implies state.written == state.given and hasReader(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  val theLastToLeaveCancelsTheSender: bool = and {
    state.sender == Cancelled implies (state.publisher.in(Set(ClosedByLeaving, ClosedByTimeout)) and not(hasReader(state))),
    state.publisher.in(Set(ClosedByLeaving, ClosedByTimeout)) implies state.sender != Sending,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  val whoStaysToTheEndHasSomethingToRead: bool = state.publisher == Draining implies
    ofBoth(state, (seen, cursor) => seen.phase == Reading implies cursor.at < state.written)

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
