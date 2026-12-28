// spec-kind: interface
// How the typed StashBuffer lends a message out while it is read (#1312).
//
// Pekko v2.0.0's `StashBufferImpl` (`head`, `foreach`, `exists`) reads the
// value of a node in place on the actor's single thread, and the reader may
// use the same buffer. fraktor's buffer is shared by handles and a message
// only has to be `Send`, so a reader takes the message out of the buffer under
// the buffer's lock, reads it with no lock held, and puts it back. This model
// keeps only that loan; the order and the counts of `unstash` are the model
// `stash_buffer.qnt`.
//
// A read walks the buffer from the head, lending each message in turn, as
// `exists` does, so reading the message at position `i` fails when any
// message at a position up to `i` is lent out. Taking the head fails when the
// head is lent out. A failed read or take changes nothing; the reader gets a
// panic that names the position. A read nested in another read returns first,
// so the loans form a stack. `clear` removes the lent messages too; a message
// whose entry is gone when it comes back is dropped, as the clear meant.
module stash_buffer_lending {
  pure val Capacity = 3
  pure val EmptyEntries = [0, 0, 0]
  pure val MaxId = 5

  // The FIFO has three slots. Allocated ids start at 1, leaving 0 for empty
  // slots at the tail. The capacity stays visible to the model checker.
  // Marks refer to buffered ids. A read can still hold an id after `clear`.
  var entries: List[int]
  var markedLent: Set[int]
  // The ids lent out, the innermost read last.
  var loans: List[int]
  var delivered: List[int]
  var cleared: Set[int]
  var nextId: int
  var failures: int

  pure def setOf(list: List[int]): Set[int] = list.foldl(Set(), (acc, id) => acc.union(Set(id)))
  val bufferedIds = setOf(entries).exclude(Set(0))
  val buffered = entries.select(id => id != 0)
  val entryCount = entries.foldl(0, (count, id) => if (id == 0) count else count + 1)
  val withoutHead = entries.tail().append(0)
  def hasEntry(position: int): bool = 0 <= position and position < Capacity and entries[position] != 0
  def anyLentUpTo(position: int): bool =
    0.to(Capacity - 1).exists(i => i <= position and markedLent.contains(entries[i]))

  action keepRest = all { delivered' = delivered, cleared' = cleared, nextId' = nextId }

  action init = all {
    entries' = EmptyEntries,
    markedLent' = Set(),
    loans' = [],
    delivered' = [],
    cleared' = Set(),
    nextId' = 1,
    failures' = 0,
  }

  action stash = all {
    nextId <= MaxId,
    entryCount < Capacity,
    entries' = entries.replaceAt(entryCount, nextId),
    markedLent' = markedLent,
    nextId' = nextId + 1,
    loans' = loans,
    delivered' = delivered,
    cleared' = cleared,
    failures' = failures,
  }

  // Reads the message at `position` and keeps it lent out until `giveBack`.
  action lend(position: int): bool = all {
    hasEntry(position),
    val blocked = anyLentUpTo(position)
    val id = entries[position]
    all {
      markedLent' = if (blocked) markedLent else markedLent.union(Set(id)),
      loans' = if (blocked) loans else loans.append(id),
      failures' = if (blocked) failures + 1 else failures,
    },
    entries' = entries,
    keepRest,
  }

  // The innermost read returns its message.
  action giveBack = all {
    loans.length() > 0,
    markedLent' = markedLent.exclude(Set(loans[loans.length() - 1])),
    loans' = loans.slice(0, loans.length() - 1),
    entries' = entries,
    failures' = failures,
    keepRest,
  }

  // Takes the head as `unstash` does.
  action takeHead = all {
    hasEntry(0),
    val id = entries[0]
    val lent = markedLent.contains(id)
    all {
      entries' = if (lent) entries else withoutHead,
      delivered' = if (lent) delivered else delivered.append(id),
      failures' = if (lent) failures + 1 else failures,
    },
    markedLent' = markedLent,
    loans' = loans,
    cleared' = cleared,
    nextId' = nextId,
  }

  action clear = all {
    entries' = EmptyEntries,
    markedLent' = Set(),
    cleared' = cleared.union(bufferedIds),
    loans' = loans,
    delivered' = delivered,
    nextId' = nextId,
    failures' = failures,
  }

  // Negative-control bug actions (#1885).
  action takeHeadBugRemovesLentHead = all {
    hasEntry(0),
    markedLent.contains(entries[0]),
    entries' = withoutHead,
    markedLent' = markedLent.exclude(Set(entries[0])),
    delivered' = delivered,
    failures' = failures + 1,
    loans' = loans,
    cleared' = cleared,
    nextId' = nextId,
  }

  action lendBugWithoutMarking(position: int): bool = all {
    hasEntry(position),
    not(anyLentUpTo(position)),
    entries' = entries,
    markedLent' = markedLent,
    loans' = loans.append(entries[position]),
    failures' = failures,
    keepRest,
  }

  action takeHeadBugDeliversLentHead = all {
    hasEntry(0),
    markedLent.contains(entries[0]),
    entries' = withoutHead,
    markedLent' = markedLent.exclude(Set(entries[0])),
    delivered' = delivered.append(entries[0]),
    failures' = failures,
    loans' = loans,
    cleared' = cleared,
    nextId' = nextId,
  }

  action step = any {
    stash,
    nondet position = 0.to(Capacity - 1).oneOf()
    lend(position),
    giveBack,
    takeHead,
    // Clearing an empty FIFO adds no reachable state. Keep the self-loop
    // when every id has been allocated and there is no loan to return.
    all { hasEntry(0) or (nextId > MaxId and loans.length() == 0), clear },
  }

  // Every message stashed is in the buffer, was taken, or was cleared.
  val noMessageLost = 1.to(MaxId).forall(id =>
    id >= nextId or bufferedIds.contains(id) or cleared.contains(id)
      or delivered.indices().exists(i => delivered[i] == id))
  // A message is marked lent exactly while a read holds it.
  def isLoaned(id: int): bool = loans.indices().exists(i => loans[i] == id)
  val lentWhileLoaned = 1.to(MaxId).forall(id =>
    markedLent.contains(id) == (bufferedIds.contains(id) and isLoaned(id)))
  val takenNeverLent = delivered.indices().forall(i => not(isLoaned(delivered[i])))
  val invariant = noMessageLost and lentWhileLoaned and takenNeverLent

  // Taking the head while it is read fails and keeps it; it is taken after
  // the read returns.
  run takeLentHeadTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(takeHead)
      .then(giveBack)
      .then(takeHead)
      .expect(buffered == [2] and delivered == [1] and failures == 1)

  // Reading the head again while it is lent fails at position 0, delivers
  // nothing, preserves [1, 2] after returning, and allows subsequent normal
  // reads and unstash(1).
  run lendAgainTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(lend(0))
      .then(giveBack)
      .then(lend(0))
      .then(giveBack)
      .then(takeHead)
      .expect(buffered == [2] and delivered == [1] and loans == [] and failures == 1)

  // A read of a later message walks past the lent head and fails; a read of
  // an earlier message while a later one is lent succeeds, and the earlier
  // message can be read again as soon as that read returns.
  run nestedReadsTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(lend(1))
      .then(giveBack)
      .then(lend(1))
      .then(lend(0))
      .then(giveBack)
      .then(lend(0))
      .then(giveBack)
      .then(giveBack)
      .expect(buffered == [1, 2] and loans == [] and failures == 1)

  // A clear during a read removes the lent message, and it is dropped when it
  // comes back.
  run clearWhileLentTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(clear)
      .then(giveBack)
      .expect(buffered == [] and cleared == Set(1, 2) and failures == 0)

  // The head is taken while a later message is read, and the later message
  // comes back in place.
  run takeHeadWhileLaterLentTest =
    init
      .then(stash).then(stash)
      .then(lend(1))
      .then(takeHead)
      .then(stash)
      .then(giveBack)
      .expect(buffered == [2, 3] and delivered == [1] and failures == 0)

  // Negative control: removing a lent head before refusing loses the message.
  run bugTakeHeadRemovesLentHeadTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(takeHeadBugRemovesLentHead)
      .expect(not(noMessageLost) and not(invariant))

  // Negative control: lending without marking breaks lentWhileLoaned.
  run bugLendWithoutMarkingTest =
    init
      .then(stash)
      .then(lendBugWithoutMarking(0))
      .expect(not(lentWhileLoaned) and not(invariant))

  // Negative control: delivering a lent head while loaned breaks takenNeverLent.
  run bugTakeHeadDeliversLentHeadTest =
    init
      .then(stash).then(stash)
      .then(lend(0))
      .then(takeHeadBugDeliversLentHead)
      .expect(not(takenNeverLent) and not(invariant))
}
