// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Reliable Delivery of messages in chunks: a producer controller splits a message and sends as many
// chunks as the consumer controller requested, and the consumer controller puts the message together
// before it delivers it, also when chunks are lost or the producer controller starts again (#433).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:351-374, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:498-549
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:565-669, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ProducerControllerSpec.scala:264-307
// Differences: none.
//
// A step ends when both controllers are at rest. Requests, acknowledgements and resends are not lost,
// and the timer that sends the first message again does not fire
// (`typed_delivery_retry_contract.qnt` covers these).
//
// The contract is `init` and `walk`, which the replays play. `quint verify` takes `init` and `step`, in two
// steps: `enterCheckpoint` puts the model into one of five checkpoints, and then every action from there has
// to keep `invariant`. Each checkpoint is one state, which a walk of the contract reaches
// (`...CheckpointTest`). They stand where the actions branch: chunks held behind a delivery, chunks sent
// again, a lost rest of a message, and a restart behind an incomplete message. A step from any state is too
// much for the solver in the time of a pull request.
// `isConsistent` says more than `invariant` about a state. `quint test` checks it on walks only.
//
// `confirm` runs four parts of `confirmDelivered` at once, which is too much for one step of the solver.
// In `step` each part is a step: `askForMore`, then `takeHeld` until the consumer controller is at rest
// (`confirmInPartsTest`). `HELD_HALFWAY` is a state between two parts.
module typed_delivery_chunked_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:101
  // The `Request` of a consumer controller. The contract of `only-flow-control` imports it.
  type Asked = { confirmed: int, through: int, viaTimeout: bool }
}

module typed_delivery_chunked_contract {
  import typed_delivery_chunked_rules.*

  // fraktor-added: a small window. The number of messages in flight between the two controllers.
  pure val WINDOW: int = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553
  pure val NOTHING_DELIVERED: Delivered = { seq: 0, parts: [], whole: true, mark: false }

  // fraktor-added: the longest `unconfirmed`. Three confirmed chunks, or two collected ones, that the
  // producer controller does not know of yet, and the rest of the window.
  pure val MOST_UNCONFIRMED: int = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553-605
  // A message waits for its confirmation, and the two chunks of the next one are held.
  pure val HELD_BEHIND_DELIVERY: State = {
    sent: 5, through: 6, open: true,
    unconfirmed: [
      { seq: 1, mark: true, begins: true, ends: false },
      { seq: 2, mark: false, begins: false, ends: false },
      { seq: 3, mark: false, begins: false, ends: true },
      { seq: 4, mark: false, begins: true, ends: false },
      { seq: 5, mark: false, begins: false, ends: true },
    ],
    remaining: [],
    wire: [],
    associated: true, received: 3, confirmed: 0, window: 6, resending: false,
    collected: [],
    stash: [
      { seq: 4, mark: false, begins: true, ends: false },
      { seq: 5, mark: false, begins: false, ends: true },
    ],
    delivered: { seq: 3, parts: [1, 2, 3], whole: true, mark: true }, asked: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:600-605
  // The same message is confirmed, and the held chunks are not taken yet.
  pure val HELD_HALFWAY: State = {
    sent: 5, through: 6, open: true,
    unconfirmed: [
      { seq: 4, mark: false, begins: true, ends: false },
      { seq: 5, mark: false, begins: false, ends: true },
    ],
    remaining: [],
    wire: [],
    associated: true, received: 3, confirmed: 3, window: 6, resending: false,
    collected: [],
    stash: [
      { seq: 4, mark: false, begins: true, ends: false },
      { seq: 5, mark: false, begins: false, ends: true },
    ],
    delivered: NOTHING_DELIVERED, asked: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:323-332
  // The second chunk was lost, and the producer controller sent from there again.
  pure val SENT_AGAIN: State = {
    sent: 3, through: 4, open: true,
    unconfirmed: [
      { seq: 1, mark: true, begins: true, ends: false },
      { seq: 2, mark: false, begins: false, ends: false },
      { seq: 3, mark: false, begins: false, ends: true },
    ],
    remaining: [],
    wire: [
      { seq: 2, mark: false, begins: false, ends: false },
      { seq: 3, mark: false, begins: false, ends: true },
    ],
    associated: true, received: 1, confirmed: 0, window: 4, resending: true,
    collected: [
      { seq: 1, mark: true, begins: true, ends: false },
    ],
    stash: [],
    delivered: NOTHING_DELIVERED, asked: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:465-473
  // The rest of a message was lost, and nothing is on its way.
  pure val REST_LOST: State = {
    sent: 3, through: 4, open: true,
    unconfirmed: [
      { seq: 1, mark: true, begins: true, ends: false },
      { seq: 2, mark: false, begins: false, ends: false },
      { seq: 3, mark: false, begins: false, ends: true },
    ],
    remaining: [],
    wire: [],
    associated: true, received: 1, confirmed: 0, window: 4, resending: false,
    collected: [
      { seq: 1, mark: true, begins: true, ends: false },
    ],
    stash: [],
    delivered: NOTHING_DELIVERED, asked: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:299-345
  // The producer controller started again behind two chunks of an incomplete message.
  pure val RESTARTED_BEHIND_PART: State = {
    sent: 1, through: 1, open: false,
    unconfirmed: [
      { seq: 1, mark: true, begins: true, ends: false },
    ],
    remaining: [
      { seq: 2, mark: false, begins: false, ends: true },
    ],
    wire: [
      { seq: 1, mark: true, begins: true, ends: false },
    ],
    associated: false, received: 2, confirmed: 0, window: 6, resending: false,
    collected: [
      { seq: 1, mark: true, begins: true, ends: false },
      { seq: 2, mark: false, begins: false, ends: false },
    ],
    stash: [],
    delivered: NOTHING_DELIVERED, asked: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/ConsumerController.scala:168-200
  type Chunk = { seq: int, mark: bool, begins: bool, ends: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/ConsumerController.scala:99-103
  // `seq` is 0 when no message waits for its confirmation. `parts` are the sequences of its chunks.
  type Delivered = { seq: int, parts: List[int], whole: bool, mark: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:130-142
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:94-103
  // `open`: the producer was asked for a message. `wire`: chunks on their way to the consumer controller.
  // `associated`: the consumer controller knows the current producer controller. `asked`: the requests
  // of the last step.
  type State = {
    sent: int, through: int, open: bool, unconfirmed: List[Chunk], remaining: List[Chunk],
    wire: List[Chunk],
    associated: bool, received: int, confirmed: int, window: int, resending: bool,
    collected: List[Chunk], stash: List[Chunk], delivered: Delivered,
    asked: List[Asked],
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:240-262
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:211-226
  pure val initial: State = {
    sent: 0, through: 1, open: true, unconfirmed: [], remaining: [], wire: [],
    associated: false, received: 0, confirmed: 0, window: 0, resending: false,
    collected: [], stash: [], delivered: NOTHING_DELIVERED, asked: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:405-447
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:714-733
  // Each chunk is sent while the limit allows it. The last one asks the producer for another message.
  pure def sendAllowed(s: State): State = {
    val room = s.through - s.sent
    val count = if (room < s.remaining.length()) room else s.remaining.length()
    if (count > 0) {
      val chunks = s.remaining.slice(0, count)
      {
        ...s,
        sent: s.sent + count,
        unconfirmed: s.unconfirmed.concat(chunks),
        wire: s.wire.concat(chunks),
        remaining: s.remaining.slice(count, s.remaining.length()),
        open: count == s.remaining.length() and s.sent + count < s.through,
      }
    } else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:645-663
  pure def resend(s: State, from: int): State =
    { ...s, wire: s.wire.concat(s.unconfirmed.select(chunk => chunk.seq >= from)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:463-523
  pure def request(s: State, asked: Asked): State = {
    val kept = {
      ...s,
      asked: s.asked.append(asked),
      unconfirmed: s.unconfirmed.select(chunk => chunk.seq > asked.confirmed),
    }
    val resent = if (asked.viaTimeout or asked.confirmed == 1) resend(kept, 0) else kept
    val raised = {
      ...resent,
      through: asked.through,
      open: s.open or (s.remaining.length() == 0 and asked.through > s.sent + 1),
    }
    if (asked.through > s.through) sendAllowed(raised) else resent
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:498-549
  pure def deliver(s: State, chunk: Chunk): State = {
    val earlier = if (chunk.begins) [] else s.collected
    val all_chunks = earlier.append(chunk)
    val taken = { ...s, received: chunk.seq, resending: false }
    if (chunk.ends) {
      ...taken,
      collected: [],
      delivered: {
        seq: chunk.seq,
        parts: all_chunks.foldl([], (seqs, part) => seqs.append(part.seq)),
        whole: all_chunks[0].begins,
        mark: all_chunks[0].mark,
      },
    }
    else if (s.window - chunk.seq == WINDOW / 2) {
      val through = s.window + WINDOW / 2
      val collecting = { ...taken, collected: all_chunks, window: through }
      val asked = { confirmed: s.confirmed, through: through, viaTimeout: false }
      request(collecting, asked)
    }
    else { ...taken, collected: all_chunks }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:722-735
  pure def retryRequest(s: State): State =
    request(s, { confirmed: s.confirmed, through: s.window, viaTimeout: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:299-345
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:373-413
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:434-463
  pure def arrive(s: State, chunk: Chunk): State =
    if (not(s.associated)) {
      val through = chunk.seq - 1 + WINDOW
      val connected = { ...s, associated: true, confirmed: 0, window: through }
      val asked = { confirmed: 0, through: through, viaTimeout: false }
      val requested = request(connected, asked)
      deliver(requested, chunk)
    }
    else if (chunk.seq == s.received + 1) deliver(s, chunk)
    else if (chunk.seq > s.received and not(s.resending))
      resend({ ...s, stash: [], resending: true }, s.received + 1)
    else if (chunk.mark) retryRequest(s)
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:607-629
  pure def hold(s: State, chunk: Chunk): State =
    if (chunk.seq < s.delivered.seq + s.stash.length() + 1 or s.stash.length() >= WINDOW) s
    else { ...s, stash: s.stash.append(chunk) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:528-531
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:600-605
  pure def unstash(s: State): State =
    if (s.delivered.seq == 0 and s.stash.length() > 0) {
      val rest = { ...s, stash: s.stash.tail() }
      val chunk = s.stash[0]
      arrive(rest, chunk)
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553-605
  pure def confirmDelivered(s: State): State = {
    val seq = s.delivered.seq
    val extends = s.window - seq == WINDOW / 2
    val through =
      if (s.delivered.mark) seq - 1 + WINDOW
      else if (extends) s.window + WINDOW / 2
      else s.window
    val done = { ...s, confirmed: seq, window: through, delivered: NOTHING_DELIVERED }
    val asked = { confirmed: seq, through: through, viaTimeout: false }
    val asking = if (s.delivered.mark or extends) request(done, asked) else done
    val once = unstash(asking)
    val twice = unstash(once)
    unstash(twice)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:361-373
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:754-765
  pure def split(last: int, count: int): List[Chunk] = {
    [1, 2, 3].slice(0, count).foldl([], (chunks, i) => chunks.append({
      seq: last + i, mark: last + i == 1, begins: i == 1, ends: i == count,
    }))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:794-799
  pure def answer(s: State, count: int): State = {
    val answered = { ...s, asked: [], remaining: split(s.sent, count) }
    sendAllowed(answered)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:754-765
  // Three chunks at most, so two of them are never the last one of their message.
  pure def areMessages(chunks: List[Chunk], before: int): bool =
    chunks.indices().forall(i => and {
      chunks[i].seq == before + 1 + i,
      chunks[i].mark == (chunks[i].seq == 1),
      chunks[i].begins == (if (i == 0) true else chunks[i - 1].ends),
      i >= 2 implies (chunks[i].ends or chunks[i - 1].ends or chunks[i - 2].ends),
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:240-262
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:405-447
  // What the producer controller keeps starts with a first chunk and ends with a last one.
  pure def producerKeeps(s: State): bool = {
    val base = s.sent - s.unconfirmed.length()
    val kept = s.unconfirmed.concat(s.remaining)
    and {
      0 <= base,
      s.unconfirmed.length() <= MOST_UNCONFIRMED,
      s.remaining.length() <= 2,
      areMessages(kept, base),
      kept.length() > 0 implies kept[kept.length() - 1].ends,
      s.remaining.length() > 0 implies (s.unconfirmed.length() > 0 and s.sent == s.through),
      s.sent <= s.through,
      s.open implies (s.sent < s.through and s.remaining.length() == 0),
    }
  }

  // fraktor-added: chunk `seq` is the last one of its message. The producer controller keeps it, or
  // everything up to it is confirmed.
  pure def endsMessage(s: State, seq: int): bool = {
    val base = s.sent - s.unconfirmed.length()
    or {
      seq == base,
      s.unconfirmed.indices().exists(i => base + 1 + i == seq and s.unconfirmed[i].ends),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:498-549
  // Also right after the producer controller started again, when nothing of this belongs to it.
  pure def consumerKeeps(s: State): bool = and {
    0 <= s.confirmed,
    s.collected.length() <= 2,
    s.collected.indices().forall(i => s.collected[i] == {
      seq: s.confirmed + 1 + i, mark: s.confirmed + 1 + i == 1, begins: i == 0, ends: false,
    }),
    if (s.delivered.seq == 0) and {
      s.delivered == NOTHING_DELIVERED,
      s.received == s.confirmed + s.collected.length(),
      // Only between two parts of a confirmation.
      s.stash.length() > 0 implies (s.associated and not(s.resending)),
    } else and {
      s.associated,
      not(s.resending),
      s.delivered.seq == s.received,
      s.collected.length() == 0,
      1 <= s.delivered.parts.length(),
      s.delivered.parts.length() <= 3,
      s.received == s.confirmed + s.delivered.parts.length(),
      s.delivered.parts.indices().forall(i => s.delivered.parts[i] == s.confirmed + 1 + i),
      s.delivered.whole,
      s.delivered.mark == (s.confirmed == 0),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:299-345
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:373-413
  // The two controllers agree on the window, and on where the messages end.
  pure def controllersAgree(s: State): bool = {
    val base = s.sent - s.unconfirmed.length()
    if (s.associated) and {
      1 <= s.received,
      s.received <= s.sent,
      base <= s.confirmed,
      s.window == s.through,
      s.window == s.received + 3 or
        s.window == s.received + (if (s.delivered.seq > 0) 2 else 4),
      // Only one confirmation, which did not ask for more, is unknown to the producer controller.
      base < s.confirmed implies s.window == s.confirmed + 3,
      s.confirmed <= base + 3,
      endsMessage(s, s.confirmed),
      s.delivered.seq > 0 implies endsMessage(s, s.received),
      s.unconfirmed.indices().forall(i => and {
        s.confirmed < base + 1 + i,
        base + 1 + i < s.received + (if (s.delivered.seq > 0) 0 else 1),
      } implies not(s.unconfirmed[i].ends)),
    } else and {
      base == 0,
      s.sent <= 1,
      s.through == 1,
    }
  }

  // fraktor-added: a chunk on its way is one that the producer controller keeps, or an old one.
  pure def isKnown(s: State, chunk: Chunk): bool = and {
    1 <= chunk.seq,
    chunk.mark == (chunk.seq == 1),
    or {
      s.associated and chunk.seq <= s.received,
      s.unconfirmed.indices().exists(i => s.unconfirmed[i] == chunk),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:607-629
  pure def isConsistent(s: State): bool = and {
    producerKeeps(s),
    consumerKeeps(s),
    controllersAgree(s),
    s.wire.indices().forall(i => isKnown(s, s.wire[i])),
    s.stash.length() <= 3,
    s.stash.indices().forall(i => s.stash[i].seq > s.received + i and isKnown(s, s.stash[i])),
  }

  // fraktor-added: no confirmation is halfway, as after every step of the contract.
  pure def isAtRest(s: State): bool = s.delivered.seq > 0 or s.stash.length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:553-598
  // `confirmDelivered` before it takes the held chunks.
  pure def withRequest(s: State): State = {
    val seq = s.delivered.seq
    val extends = s.window - seq == WINDOW / 2
    val through =
      if (s.delivered.mark) seq - 1 + WINDOW
      else if (extends) s.window + WINDOW / 2
      else s.window
    val done = { ...s, confirmed: seq, window: through, delivered: NOTHING_DELIVERED }
    val asked = { confirmed: seq, through: through, viaTimeout: false }
    if (s.delivered.mark or extends) request(done, asked) else done
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:566-573
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ProducerControllerSpec.scala:299-304
  action sendOne: bool = all { state.open, state' = answer(state, 1) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:597-610
  action sendTwo: bool = all { state.open, state' = answer(state, 2) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ProducerControllerSpec.scala:280-297
  action sendThree: bool = all { state.open, state' = answer(state, 3) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:588-592
  action pass: bool = all {
    state.wire.length() > 0,
    val chunk = state.wire[0]
    val s = { ...state, asked: [], wire: state.wire.tail() }
    state' = if (s.delivered.seq > 0) hold(s, chunk) else arrive(s, chunk),
  }

  // fraktor-added: a chunk is lost. The first one of a producer controller arrives in the end, because
  // it is sent again until it is confirmed.
  action lose: bool = all {
    state.wire.length() > 0,
    state.associated,
    state' = { ...state, asked: [], wire: state.wire.tail() },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:594-595
  action confirm: bool = all {
    state.delivered.seq > 0,
    val s = { ...state, asked: [] }
    state' = confirmDelivered(s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:347-348
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:465-473
  action retry: bool = all {
    state.associated,
    state.delivered.seq == 0,
    state.wire.length() == 0,
    val s = { ...state, asked: [] }
    state' = if (s.resending) resend(s, s.received + 1) else retryRequest(s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ReliableDeliverySpec.scala:189-198
  // What is on its way is lost. The consumer controller notices the change with the next first chunk.
  action restartProducer: bool = all {
    state.sent > 0,
    state.delivered.seq == 0,
    state' = {
      ...state,
      sent: 0, through: 1, open: true, unconfirmed: [], remaining: [], wire: [],
      associated: false, asked: [],
    },
  }

  // fraktor-added: next-state relation of the contract. The replays play it from `init`.
  action walk: bool = any { sendOne, sendTwo, sendThree, pass, lose, confirm, retry, restartProducer }

  // fraktor-added: only long messages and restarts, so that a walk often leaves incomplete ones behind.
  action restartStep: bool = any { sendTwo, sendThree, pass, confirm, restartProducer }

  // fraktor-added: `quint verify` starts here. No walk comes back to a state without a received chunk.
  action enterCheckpoint: bool = all {
    state.received == 0,
    any {
      state' = HELD_BEHIND_DELIVERY,
      state' = HELD_HALFWAY,
      state' = SENT_AGAIN,
      state' = REST_LOST,
      state' = RESTARTED_BEHIND_PART,
    },
  }

  // fraktor-added: the first part of `confirm`.
  action askForMore: bool = all {
    state.delivered.seq > 0,
    val s = { ...state, asked: [] }
    state' = withRequest(s),
  }

  // fraktor-added: one of the other parts of `confirm`.
  action takeHeld: bool = all {
    not(isAtRest(state)),
    state' = unstash(state),
  }

  // fraktor-added: one of the checkpoints, and then `walk` with `confirm` in its parts.
  action step: bool = any {
    enterCheckpoint,
    all {
      state.received > 0,
      isAtRest(state),
      any { sendOne, sendTwo, sendThree, pass, lose, retry, restartProducer, askForMore },
    },
    takeHeld,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:593
  // A delivered message has every chunk once and in order, from its first chunk on.
  val deliversWholeMessages: bool = and {
    state.delivered.whole,
    state.delivered.parts.indices().forall(i =>
      state.delivered.parts[i] == state.delivered.seq - state.delivered.parts.length() + 1 + i),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:449-461
  val invariant: bool = and {
    deliversWholeMessages,
    state.sent <= state.through,
    state.open implies (state.sent < state.through and state.remaining.length() == 0),
    // At rest, only the limit keeps chunks back.
    state.remaining.length() > 0 implies state.sent == state.through,
    state.associated implies state.confirmed <= state.received,
    state.delivered.seq > 0 implies state.collected.length() == 0,
    // `confirmDelivered` takes at most three held chunks.
    state.stash.length() <= 3,
  }

  // fraktor-added: what every state of a walk keeps.
  val consistent: bool = isConsistent(state) and invariant

  // fraktor-added: the parts of `confirm` together are `confirm`, and they end at rest.
  val confirmsInParts: bool = state.delivered.seq > 0 implies {
    val s = { ...state, asked: [] }
    val asking = withRequest(s)
    val once = unstash(asking)
    val twice = unstash(once)
    val confirmed = unstash(twice)
    confirmed == confirmDelivered(s) and isAtRest(confirmed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ProducerControllerSpec.scala:264-307
  run chunkLargeMessagesTest = init
    .then(sendThree).expect(state.wire == [{ seq: 1, mark: true, begins: true, ends: false }] and not(state.open))
    .then(pass).expect(and {
      state.asked == [{ confirmed: 0, through: 4, viaTimeout: false }],
      state.wire == [
        { seq: 2, mark: false, begins: false, ends: false },
        { seq: 3, mark: false, begins: false, ends: true },
      ],
      state.open,
    })
    .then(sendOne).expect(state.wire[2] == { seq: 4, mark: false, begins: true, ends: true } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/ConsumerControllerSpec.scala:565-616
  // The window is half used at the second chunk, which asks for more.
  run collectAndAssembleTest = init
    .then(sendThree).then(pass).expect(state.delivered == NOTHING_DELIVERED)
    .then(pass).expect(state.asked == [{ confirmed: 0, through: 6, viaTimeout: false }])
    .then(pass).expect(state.delivered.seq == 3 and state.delivered.parts == [1, 2, 3])
    .then(confirm).expect(state.asked == [{ confirmed: 3, through: 6, viaTimeout: false }])
    .then(sendTwo).then(pass).then(pass).expect(state.delivered.parts == [4, 5] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:323-332
  run lostChunkIsSentAgainTest = init
    .then(sendThree).then(pass).then(lose)
    .then(pass).expect(state.resending and state.wire.length() == 2)
    .then(pass).then(pass).expect(state.delivered.parts == [1, 2, 3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:499
  run restartDropsIncompleteMessageTest = init
    .then(sendThree).then(pass).then(pass).expect(state.collected.length() == 2)
    .then(restartProducer).expect(state.collected.length() == 2)
    .then(sendTwo).then(pass).then(pass).expect(state.delivered.parts == [1, 2] and invariant)

  // fraktor-added: a walk reaches `HELD_BEHIND_DELIVERY`. No action reads `asked`.
  run heldBehindDeliveryCheckpointTest = init.then(sendThree).then(pass).then(pass).then(pass)
    .then(sendTwo).then(pass).then(pass)
    .expect({ ...state, asked: [] } == HELD_BEHIND_DELIVERY and isConsistent(state))

  // fraktor-added: a walk reaches `HELD_HALFWAY`. No action reads `asked`.
  run heldHalfwayCheckpointTest = init.then(sendThree).then(pass).then(pass).then(pass)
    .then(sendTwo).then(pass).then(pass).then(askForMore)
    .expect({ ...state, asked: [] } == HELD_HALFWAY and isConsistent(state))

  // fraktor-added: a walk reaches `SENT_AGAIN`. No action reads `asked`.
  run sentAgainCheckpointTest = init.then(sendThree).then(pass).then(lose).then(pass)
    .expect({ ...state, asked: [] } == SENT_AGAIN and isConsistent(state))

  // fraktor-added: a walk reaches `REST_LOST`. No action reads `asked`.
  run restLostCheckpointTest = init.then(sendThree).then(pass).then(lose).then(lose)
    .expect({ ...state, asked: [] } == REST_LOST and isConsistent(state))

  // fraktor-added: a walk reaches `RESTARTED_BEHIND_PART`. No action reads `asked`.
  run restartedBehindPartCheckpointTest = init.then(sendThree).then(pass).then(pass)
    .then(restartProducer).then(sendTwo)
    .expect({ ...state, asked: [] } == RESTARTED_BEHIND_PART and isConsistent(state))

  // fraktor-added: every action from a checkpoint, by simulation.
  run stepFromCheckpointTest = init.then(enterCheckpoint).expect(consistent).then(step).expect(consistent)

  // fraktor-added: walks of the contract itself.
  run confirmInPartsTest = init
    .then(20.reps(_ => all { assert(consistent and confirmsInParts), walk }))
    .expect(consistent and confirmsInParts)
}
