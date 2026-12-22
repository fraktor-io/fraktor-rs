// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/util/MessageBuffer.scala.
// MessageBuffer keeps (message, sender) entries first in, first out: append adds at the tail
// (:57-68), dropHead drops the head and does nothing on an empty buffer (:73-78), foreach
// visits the entries in append order (:107-113), and filterNot drops the entries the predicate
// matches and keeps the order of the rest (:127-158).
// MessageBufferMap keeps one buffer per id: add creates an empty buffer only when the id has
// none (:224-238), append creates the buffer when needed (:247-250), remove drops the id
// (:257-259), and contains, getOrEmpty and totalSize read the buffers (:215-222, :280-293).
// The port iterates ids in sorted order, where the original's hash map order is unspecified.
module message_buffer {
  type Entry = { message: int, sender: int }
  type Listed = { id: int, entries: List[Entry] }

  // The MessageBuffer under test, head first.
  var buffer: List[Entry]
  // The MessageBufferMap under test, stored as flat bounded slots per id (0..2)
  // to avoid dynamic `int -> List[Entry]` map/fold SMT encoding in Apalache.
  var has0: bool
  var buf0: List[Entry]
  var has1: bool
  var buf1: List[Entry]
  var has2: bool
  var buf2: List[Entry]
  // The map entries in ascending id order: what MessageBufferMap.for_each visits.
  var buffers: List[Listed]

  pure val Ids = 0.to(2)
  pure val Values = 1.to(3)
  pure val MaxLength = 3

  pure def listedSlots(
    h0: bool, b0: List[Entry],
    h1: bool, b1: List[Entry],
    h2: bool, b2: List[Entry]
  ): List[Listed] =
    if (h0) (
      if (h1) (
        if (h2) [{ id: 0, entries: b0 }, { id: 1, entries: b1 }, { id: 2, entries: b2 }]
        else [{ id: 0, entries: b0 }, { id: 1, entries: b1 }]
      ) else (
        if (h2) [{ id: 0, entries: b0 }, { id: 2, entries: b2 }]
        else [{ id: 0, entries: b0 }]
      )
    ) else (
      if (h1) (
        if (h2) [{ id: 1, entries: b1 }, { id: 2, entries: b2 }]
        else [{ id: 1, entries: b1 }]
      ) else (
        if (h2) [{ id: 2, entries: b2 }]
        else []
      )
    )

  val totalMapSize: int = buf0.length() + buf1.length() + buf2.length()

  val byId: int -> List[Entry] = {
    val m0 = if (has0) Map(0 -> buf0) else Map()
    val m1 = if (has1) m0.put(1, buf1) else m0
    if (has2) m1.put(2, buf2) else m1
  }

  pure def totalSize(m: int -> List[Entry]): int = m.keys().fold(0, (n, i) => n + m.get(i).length())

  action init = all {
    buffer' = [],
    has0' = false,
    buf0' = [],
    has1' = false,
    buf1' = [],
    has2' = false,
    buf2' = [],
    buffers' = [],
  }

  action onBuffer(after: List[Entry]): bool = all {
    buffer' = after,
    has0' = has0,
    buf0' = buf0,
    has1' = has1,
    buf1' = buf1,
    has2' = has2,
    buf2' = buf2,
    buffers' = buffers,
  }

  action onSlots(
    h0: bool, b0: List[Entry],
    h1: bool, b1: List[Entry],
    h2: bool, b2: List[Entry]
  ): bool = all {
    buffer' = buffer,
    has0' = h0,
    buf0' = b0,
    has1' = h1,
    buf1' = b1,
    has2' = h2,
    buf2' = b2,
    buffers' = listedSlots(h0, b0, h1, b1, h2, b2),
  }

  // MessageBuffer.scala:57-68.
  action appendEntry(message: int, sender: int): bool = onBuffer(buffer.append({ message: message, sender: sender }))

  // MessageBuffer.scala:73-78.
  action dropHead = onBuffer(if (buffer.length() > 0) buffer.slice(1, buffer.length()) else buffer)

  // MessageBuffer.scala:127-158, with a predicate on the message.
  action filterNotMessages(a: int, b: int): bool =
    onBuffer(buffer.select(e => e.message != a and e.message != b))

  action filterNotMessage(m: int): bool = filterNotMessages(m, m)

  // MessageBuffer.scala:127-158, with a predicate on the sender.
  action filterNotSender(s: int): bool = onBuffer(buffer.select(e => e.sender != s))

  // MessageBufferMap: MessageBuffer.scala:224-238.
  action add(id: int): bool =
    onSlots(
      has0 or id == 0, buf0,
      has1 or id == 1, buf1,
      has2 or id == 2, buf2,
    )

  // MessageBufferMap: MessageBuffer.scala:224-231 and :247-250.
  action appendTo(id: int, message: int, sender: int): bool = {
    val entry = { message: message, sender: sender }
    onSlots(
      has0 or id == 0, if (id == 0) buf0.append(entry) else buf0,
      has1 or id == 1, if (id == 1) buf1.append(entry) else buf1,
      has2 or id == 2, if (id == 2) buf2.append(entry) else buf2,
    )
  }

  // MessageBufferMap: MessageBuffer.scala:257-259.
  action remove(id: int): bool =
    onSlots(
      if (id == 0) false else has0, if (id == 0) [] else buf0,
      if (id == 1) false else has1, if (id == 1) [] else buf1,
      if (id == 2) false else has2, if (id == 2) [] else buf2,
    )

  action appendAny = all {
    buffer.length() < MaxLength,
    nondet m = Values.oneOf()
    nondet s = Values.oneOf()
    appendEntry(m, s),
  }
  action dropHeadAny = dropHead
  action filterAny = any {
    nondet a = Values.oneOf()
    nondet b = Values.oneOf()
    filterNotMessages(a, b),
    nondet s = Values.oneOf()
    filterNotSender(s),
  }
  action addAny = { nondet id = Ids.oneOf() add(id) }
  action appendToAny = all {
    totalMapSize < MaxLength,
    nondet id = Ids.oneOf()
    nondet m = Values.oneOf()
    appendTo(id, m, m),
  }
  action removeAny = { nondet id = Ids.oneOf() remove(id) }

  action step = any {
    appendAny,
    dropHeadAny,
    filterAny,
    addAny,
    appendToAny,
    removeAny,
  }

  val buffersListed = buffers == listedSlots(has0, buf0, has1, buf1, has2, buf2)
  val idsAscending = buffers.indices().forall(i => i == 0 or buffers[i - 1].id < buffers[i].id)

  val invariant = all {
    buffersListed,
    idsAscending,
  }

  pure def messages(es: List[Entry]): List[int] = es.foldl([], (ms, e) => ms.append(e.message))

  // MessageBufferSpec.scala:28-57, "m1".."m2" and "s1".."s2" as 1..2.
  run appendAndDropTest = init
    .then(appendEntry(1, 1))
    .then(appendEntry(2, 2))
    .expect(buffer.length() == 2 and buffer[0] == { message: 1, sender: 1 })
    .then(dropHead)
    .expect(buffer == [{ message: 2, sender: 2 }])
    .then(dropHead)
    .then(dropHead)
    .expect(invariant and buffer == [])

  // MessageBufferSpec.scala:59-71.
  run orderTest = init
    .then(appendEntry(1, 1))
    .then(appendEntry(2, 2))
    .then(appendEntry(3, 3))
    .expect(messages(buffer) == [1, 2, 3])
    .then(dropHead)
    .expect(invariant and messages(buffer) == [2, 3])

  // MessageBufferSpec.scala:73-82 and :84-93 in sequence.
  run filterNotFirstAndLastTest = init
    .then(appendEntry(1, 1))
    .then(appendEntry(2, 2))
    .then(filterNotMessage(1))
    .expect(messages(buffer) == [2])
    .then(filterNotMessage(2))
    .expect(buffer == [])
    .then(appendEntry(1, 1))
    .then(appendEntry(2, 2))
    .then(filterNotMessage(2))
    .expect(messages(buffer) == [1])
    .then(filterNotMessage(1))
    .expect(invariant and buffer == [])

  // MessageBufferSpec.scala:95-124.
  run filterNotSingleEntryTest = init
    .then(appendEntry(1, 1))
    .then(appendEntry(2, 2))
    .then(appendEntry(3, 3))
    .then(appendEntry(4, 4))
    .then(appendEntry(5, 5))
    .then(appendEntry(6, 6))
    .then(filterNotMessage(1))
    .expect(messages(buffer) == [2, 3, 4, 5, 6])
    .then(filterNotMessage(3))
    .then(filterNotMessage(4))
    .expect(messages(buffer) == [2, 5, 6])
    .then(dropHead)
    .then(filterNotMessage(6))
    .expect(messages(buffer) == [5])
    .then(appendEntry(7, 7))
    .expect(messages(buffer) == [5, 7])
    .then(filterNotMessage(5))
    .then(filterNotMessage(7))
    .expect(buffer == [])

  // MessageBufferSpec.scala:126-142.
  run filterNotSeveralTest = init
    .then(appendEntry(1, 1))
    .then(appendEntry(2, 2))
    .then(appendEntry(3, 3))
    .then(appendEntry(4, 4))
    .then(appendEntry(5, 5))
    .then(appendEntry(6, 6))
    .then(filterNotMessages(1, 2))
    .expect(messages(buffer) == [3, 4, 5, 6])
    .then(filterNotMessages(4, 5))
    .expect(messages(buffer) == [3, 6])
    .then(dropHead)
    .expect(messages(buffer) == [6])

  // MessageBufferSpec.scala:147-164, "id1" as 1.
  run mapContainsAddAppendRemoveTest = init
    .then(add(1))
    .expect(byId == Map(1 -> []))
    .then(appendTo(1, 1, 1))
    .expect(totalSize(byId) == 1)
    .then(remove(1))
    .expect(invariant and byId == Map())

  // MessageBufferSpec.scala:166-177, "id1"/"id2" as 1/2 and "m11".."m22" as 1..4.
  run mapMultipleBuffersTest = init
    .then(appendTo(1, 1, 1))
    .then(appendTo(1, 2, 2))
    .then(appendTo(2, 3, 3))
    .then(appendTo(2, 4, 4))
    .expect(invariant and totalSize(byId) == 4 and messages(byId.get(1)) == [1, 2])

  // A sender predicate, and the map's edges: add keeps a held buffer, removing an absent id
  // does nothing, an append recreates a removed id, and ids iterate in sorted order.
  run senderAndMapEdgesTest = init
    .then(appendEntry(1, 2))
    .then(appendEntry(2, 1))
    .then(appendEntry(1, 1))
    .then(filterNotSender(1))
    .expect(buffer == [{ message: 1, sender: 2 }])
    .then(filterNotMessage(2))
    .expect(buffer == [{ message: 1, sender: 2 }])
    .then(appendTo(2, 1, 3))
    .then(add(2))
    .expect(byId == Map(2 -> [{ message: 1, sender: 3 }]))
    .then(add(0))
    .then(remove(1))
    .then(appendTo(1, 2, 2))
    .expect(buffers.foldl([], (ids, b) => ids.append(b.id)) == [0, 1, 2])
    .then(remove(2))
    .then(appendTo(2, 3, 1))
    .expect(invariant and byId == Map(0 -> [], 1 -> [{ message: 2, sender: 2 }], 2 -> [{ message: 3, sender: 1 }]))
}
