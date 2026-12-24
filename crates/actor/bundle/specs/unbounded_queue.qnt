// spec-kind: impl
// #95: senders put envelopes on the default queue of a mailbox without a lock.
//
// Pekko v2.0.0's default queue takes no lock either: `UnboundedMailbox` is a
// `ConcurrentLinkedQueue`
// (actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:677-690), and
// a closed mailbox drains it to dead letters (:542-550). The list here is the
// one Pekko keeps system messages on (`DefaultSystemMessageQueue`, :487-527):
// the latest message is at the front, and a mark in place of the front says
// closed.
//
// Typed actors use this queue too, and there its shape is not Pekko's. Pekko
// gives them an `AbstractNodeQueue`
// (actor/src/main/java/org/apache/pekko/dispatch/AbstractNodeQueue.java:91-94,
// :167-188). Its sender swaps the head and then links the previous head to its
// own node, and its consumer waits for a sender that stops between the two
// steps. The consumer here waits for no sender
// (docs/pekko-differences/2412-typed-default-queue-shape.yaml).
//
// A sender puts its envelope in a node, links the node to the front it sees
// (link), and makes the node the front with a compare-and-set (publish). When
// the front has changed since, it links the node to the front there is now
// and tries again. A sender may stop between the two steps for any time.
//
// The consumer moves the whole list to its own buffer once that is empty, and
// takes envelopes from the buffer. A count moves the list as well. A drain
// closes the list, and takes the buffer and the list.
//
// Fronts and links are addresses. A node is freed once the consumer has its
// envelope, and the next node may get its address, also while a sender still
// holds the address as the front it saw.
//
// Whoever may have to schedule the mailbox looks at whether the queue holds an
// envelope: a sender after its push, and a run at its end. A look reads the
// front (glance). When no node is there, it reads the buffer and the front once
// more under the consumer's lock (lookAgain). Whoever has that lock moves no
// envelope meanwhile, so the second step sees the two at one moment. Pekko's
// consumer has no lock
// (docs/pekko-differences/2416-default-queue-consumer-lock.yaml).
//
// Every sender sends one envelope, named after it.
module unbounded_queue {
  // Integers and one record per envelope, because Apalache is slow on tagged
  // unions, maps and lists.

  // Where an envelope is.
  type Stage = int
  pure val Unsent: Stage = 0
  // In a linked node that nobody but its sender knows.
  pure val Linked: Stage = 1
  pure val Listed: Stage = 2
  pure val Buffered: Stage = 3
  pure val HandedOut: Stage = 4
  pure val Drained: Stage = 5
  pure val Refused: Stage = 6
  // Published, and then left out of the list by another sender.
  pure val Lost: Stage = 7

  // What the front and a link hold: nothing, the mark, or the address of a
  // node.
  pure val NoNode = 0
  pure val Closed = 4
  pure val ADDRESSES = 1.to(3)
  pure def isNode(front: int): bool = front != NoNode and front != Closed

  type Envelope = {
    stage: Stage,
    // The address of its node, while it has one, and the front that the node
    // is linked to.
    node: int,
    earlier: int,
    // Its place from the first envelope on, counted along the links when it
    // gets on the list.
    place: int,
    // Its place among all that were published (ghost).
    arrival: int,
  }

  pure val SENDERS = 1.to(3)

  // A look at whether the queue holds an envelope.
  type Look = int
  pure val NobodyLooks: Look = 0
  // The front was no node, and the second step comes next.
  pure val FoundNoNode: Look = 1
  pure val SaidYes: Look = 2
  pure val SaidNo: Look = 3

  type Mode = int
  pure val Normal: Mode = 0
  pure val IgnoreAChangedFront: Mode = 1
  pure val LatestFirst: Mode = 2
  pure val DrainTheBufferOnly: Mode = 3
  pure val LeaveOpen: Mode = 4
  pure val ReopenOnTake: Mode = 5
  pure val LookAtTheListOnly: Mode = 6
  pure val LookAtTheBufferFirst: Mode = 7
  pure val replayMode = Normal

  type Action =
    | Init
    | Link({ s: int, a: int })
    | Publish({ s: int })
    | Dequeue
    | Count
    | Drain
    | Glance
    | LookAgain

  var lastAction: Action
  var front: int
  // The envelope of each sender.
  var e1: Envelope
  var e2: Envelope
  var e3: Envelope
  // How many envelopes were published, how many of these the consumer has
  // moved off the list, and how many of these it has handed out or drained.
  var published: int
  var moved: int
  var gone: int
  var look: Look
  // Whether the queue was empty at some moment since the look began (ghost).
  var sawEmpty: bool
  // Whether a drain has run (ghost).
  var wasDrained: bool

  def envelope(s: int): Envelope = if (s == 1) e1 else if (s == 2) e2 else e3

  def isFree(address: int): bool = e1.node != address and e2.node != address and e3.node != address

  // The place on the list of the envelope in the node at `address`, or 0 when
  // no node there is on the list.
  def placeAt(address: int): int =
    (if (e1.stage == Listed and e1.node == address) e1.place else 0)
      + (if (e2.stage == Listed and e2.node == address) e2.place else 0)
      + (if (e3.stage == Listed and e3.node == address) e3.place else 0)

  pure val unsent: Envelope = { stage: Unsent, node: NoNode, earlier: NoNode, place: 0, arrival: 0 }

  action init = all {
    lastAction' = Init,
    front' = NoNode,
    e1' = unsent,
    e2' = unsent,
    e3' = unsent,
    published' = 0,
    moved' = 0,
    gone' = 0,
    look' = NobodyLooks,
    sawEmpty' = false,
    wasDrained' = false,
  }

  // The front and the counts after a step of a sender or of the consumer.
  action settle(nextFront: int, nextPublished: int, nextMoved: int, nextGone: int): bool = all {
    front' = nextFront,
    published' = nextPublished,
    moved' = nextMoved,
    gone' = nextGone,
    look' = look,
    sawEmpty' = (sawEmpty or nextPublished == nextGone),
  }

  // ---- a sender ------------------------------------------------------------

  action link(s: int, a: int): bool = {
    val linked = { ...unsent, stage: Linked, node: a, earlier: front }
    all {
      envelope(s).stage == Unsent,
      isFree(a),
      lastAction' = Link({ s: s, a: a }),
      e1' = if (s == 1) linked else e1,
      e2' = if (s == 2) linked else e2,
      e3' = if (s == 3) linked else e3,
      settle(front, published, moved, gone),
      wasDrained' = wasDrained,
    }
  }

  // The new front leads to the node that is at the address it is linked to
  // now, and on from there. What the list held beyond that place is lost.
  pure def reached(e: Envelope, behind: int): Envelope =
    if (e.stage == Listed and e.place > behind) { ...e, stage: Lost } else e

  action publish(s: int, mode: Mode): bool = {
    val e = envelope(s)
    val succeeds = e.earlier != Closed and (e.earlier == front or mode == IgnoreAChangedFront)
    val behind = if (not(succeeds)) published else if (isNode(e.earlier)) placeAt(e.earlier) else moved
    val mine =
      if (e.earlier == Closed) { ...e, stage: Refused, node: NoNode }
      else if (succeeds) { ...e, stage: Listed, place: behind + 1, arrival: published + 1 }
      else { ...e, earlier: front }
    all {
      e.stage == Linked,
      lastAction' = Publish({ s: s }),
      e1' = if (s == 1) mine else reached(e1, behind),
      e2' = if (s == 2) mine else reached(e2, behind),
      e3' = if (s == 3) mine else reached(e3, behind),
      settle(if (succeeds) e.node else front, if (succeeds) published + 1 else published, moved, gone),
      wasDrained' = wasDrained,
    }
  }

  // ---- the consumer --------------------------------------------------------

  // An envelope and the front once the list has moved behind the buffer.
  def buffered(e: Envelope, mode: Mode): Envelope =
    if (e.stage != Listed) e
    else { ...e, stage: Buffered, place: if (mode == LatestFirst) moved + published + 1 - e.place else e.place }

  def afterMove(mode: Mode): int = if (isNode(front) or mode == ReopenOnTake) NoNode else front

  // The first envelope of the buffer is handed out.
  def taken(e: Envelope): Envelope =
    if (e.stage == Buffered and e.place == gone + 1) { ...e, stage: HandedOut, node: NoNode } else e

  action dequeue(mode: Mode): bool = {
    val refills = moved == gone
    all {
      published > gone,
      lastAction' = Dequeue,
      e1' = taken(if (refills) buffered(e1, mode) else e1),
      e2' = taken(if (refills) buffered(e2, mode) else e2),
      e3' = taken(if (refills) buffered(e3, mode) else e3),
      settle(if (refills) afterMove(mode) else front, published, if (refills) published else moved, gone + 1),
      wasDrained' = wasDrained,
    }
  }

  action count(mode: Mode): bool = all {
    lastAction' = Count,
    e1' = buffered(e1, mode),
    e2' = buffered(e2, mode),
    e3' = buffered(e3, mode),
    settle(afterMove(mode), published, published, gone),
    wasDrained' = wasDrained,
  }

  def drained(e: Envelope, mode: Mode): Envelope = {
    val left = if (mode == DrainTheBufferOnly) e else buffered(e, mode)
    if (left.stage == Buffered) { ...left, stage: Drained, node: NoNode } else left
  }

  action drain(mode: Mode): bool = {
    val left = if (mode == DrainTheBufferOnly) moved else published
    all {
      lastAction' = Drain,
      e1' = drained(e1, mode),
      e2' = drained(e2, mode),
      e3' = drained(e3, mode),
      settle(if (mode == LeaveOpen) NoNode else Closed, published, left, left),
      wasDrained' = true,
    }
  }

  // ---- a look --------------------------------------------------------------

  action looks(step: Action, answer: Look, empty: bool): bool = all {
    lastAction' = step,
    look' = answer,
    sawEmpty' = empty,
    front' = front,
    e1' = e1,
    e2' = e2,
    e3' = e3,
    published' = published,
    moved' = moved,
    gone' = gone,
    wasDrained' = wasDrained,
  }

  action glance(mode: Mode): bool = {
    val found = if (mode == LookAtTheBufferFirst) moved > gone else isNode(front)
    all {
      look != FoundNoNode,
      looks(Glance, if (found) SaidYes else FoundNoNode, published == gone),
    }
  }

  action lookAgain(mode: Mode): bool = {
    val found = isNode(front) or (not(Set(LookAtTheListOnly, LookAtTheBufferFirst).contains(mode)) and moved > gone)
    all {
      look == FoundNoNode,
      looks(LookAgain, if (found) SaidYes else SaidNo, sawEmpty),
    }
  }

  // Senders differ only by name, and so do addresses. So the senders link their
  // nodes in the order of their names, and a sender finds no more addresses
  // than there are senders up to it.
  def linksNext(s: int, a: int): bool = a <= s and (s == 1 or envelope(s - 1).stage != Unsent)

  action step = any {
    {
      nondet s = SENDERS.oneOf()
      nondet a = ADDRESSES.oneOf()
      val stage = envelope(s).stage
      if (stage != Unsent) publish(s, replayMode)
      else all {
        linksNext(s, a),
        link(s, a),
      }
    },
    dequeue(replayMode),
    count(replayMode),
    drain(replayMode),
    if (look == FoundNoNode) lookAgain(replayMode) else glance(replayMode),
  }

  // ---- invariants ----------------------------------------------------------

  // The front is the latest envelope, so the list leads to all that the
  // consumer has not moved.
  val theFrontLeadsToAll = (if (isNode(front)) placeAt(front) else moved) == published

  // Every published envelope has its place in the order of arrival. The
  // consumer and then the drain got the first ones, each once, the buffer
  // holds the next, and the list the rest. None is lost.
  def inOrder(e: Envelope): bool =
    if (e.stage == Listed) e.place == e.arrival and moved < e.place
    else if (e.stage == Buffered) e.place == e.arrival and gone < e.place and e.place <= moved
    else if (e.stage == HandedOut or e.stage == Drained) e.place == e.arrival and e.place <= gone
    else e.arrival == 0
  val firstInFirstOut = inOrder(e1) and inOrder(e2) and inOrder(e3)

  // A drain closes the queue for good and leaves nothing on it, and only then
  // does a sender get its envelope back.
  val closedForGood = and {
    wasDrained implies front == Closed and gone == published,
    (e1.stage == Refused or e2.stage == Refused or e3.stage == Refused) implies wasDrained,
  }

  // A look says no only when the queue was empty at some moment of it. So a
  // sender that looks after its push, or a run at its end, leaves the mailbox
  // unscheduled only when somebody else has taken the message.
  val noHiddenMessage = look == SaidNo implies sawEmpty

  val invariant = all {
    theFrontLeadsToAll,
    firstInFirstOut,
    closedForGood,
    noHiddenMessage,
  }

  // ---- runs ----------------------------------------------------------------

  def isAt(s: int, stage: Stage, place: int): bool = envelope(s).stage == stage and envelope(s).place == place

  // A sender that stopped before its compare-and-set holds up neither another
  // sender nor the consumer, and its envelope comes after theirs.
  run aStoppedSenderHoldsUpNobodyTest =
    init.then(link(1, 1)).then(link(2, 2)).then(publish(2, Normal)).then(dequeue(Normal))
      .expect(isAt(2, HandedOut, 1) and e1.stage == Linked and invariant)
      .then(link(3, 3)).then(publish(3, Normal))
      .then(publish(1, Normal)).expect(e1.stage == Linked and e1.earlier == 3)
      .then(publish(1, Normal)).then(count(Normal))
      .expect(isAt(3, Buffered, 2) and isAt(1, Buffered, 3) and invariant)

  // A close waits for no sender, and the sender on its way gets its envelope
  // back.
  run aStoppedSenderIsRefusedAfterTheDrainTest =
    init.then(link(1, 1)).then(link(2, 2)).then(publish(2, Normal)).then(drain(Normal))
      .expect(isAt(2, Drained, 1) and e1.stage == Linked and invariant)
      .then(publish(1, Normal)).then(publish(1, Normal))
      .expect(e1.stage == Refused and e1.node == NoNode and invariant)

  // The first sender saw the node of the second at address 2. The consumer
  // frees that node and the third sender's node gets the address, so the
  // compare-and-set of the first succeeds and its link leads to the third.
  run aReusedAddressLeadsToTheNewNodeTest =
    init.then(link(2, 2)).then(publish(2, Normal)).then(link(1, 1)).then(dequeue(Normal))
      .then(link(3, 2)).then(publish(3, Normal))
      .then(publish(1, Normal))
      .expect(isAt(3, Listed, 2) and isAt(1, Listed, 3) and invariant)
      .then(dequeue(Normal)).then(dequeue(Normal))
      .expect(isAt(2, HandedOut, 1) and isAt(3, HandedOut, 2) and isAt(1, HandedOut, 3) and invariant)

  // The buffer goes first, and the drain takes both.
  run theDrainTakesTheBufferAndTheListTest =
    init.then(link(1, 1)).then(publish(1, Normal)).then(link(2, 2)).then(publish(2, Normal)).then(dequeue(Normal))
      .then(link(3, 1)).then(publish(3, Normal))
      .expect(isAt(2, Buffered, 2) and isAt(3, Listed, 3))
      .then(drain(Normal))
      .expect(isAt(2, Drained, 2) and isAt(3, Drained, 3) and front == Closed and invariant)

  // The front was no node when the look began. Then an envelope came and moved
  // to the buffer, where the second step finds it.
  run aLookFindsWhatMovesMeanwhileTest =
    init.then(glance(Normal)).expect(look == FoundNoNode and sawEmpty)
      .then(link(1, 1)).then(publish(1, Normal)).then(count(Normal)).then(lookAgain(Normal))
      .expect(look == SaidYes and isAt(1, Buffered, 1) and invariant)
      .then(dequeue(Normal)).then(glance(Normal)).then(lookAgain(Normal))
      .expect(look == SaidNo and invariant)

  run ignoreAChangedFrontTest =
    init.then(link(1, 1)).then(link(2, 2)).then(publish(2, Normal)).expect(invariant)
      .then(publish(1, IgnoreAChangedFront))
      .expect(not(firstInFirstOut) and e2.stage == Lost)

  run latestFirstTest =
    init.then(link(1, 1)).then(publish(1, Normal)).then(link(2, 2)).then(publish(2, Normal)).expect(invariant)
      .then(dequeue(LatestFirst))
      .expect(not(firstInFirstOut) and isAt(2, HandedOut, 1))

  run drainTheBufferOnlyTest =
    init.then(link(1, 1)).then(publish(1, Normal)).expect(invariant)
      .then(drain(DrainTheBufferOnly))
      .expect(not(closedForGood) and isAt(1, Listed, 1))

  run leaveOpenTest =
    init.then(link(1, 1)).then(publish(1, Normal)).expect(invariant)
      .then(drain(LeaveOpen))
      .expect(not(closedForGood) and front == NoNode)

  run reopenOnTakeTest =
    init.then(drain(Normal)).expect(invariant)
      .then(count(ReopenOnTake))
      .expect(not(closedForGood) and front == NoNode)

  run lookAtTheListOnlyTest =
    init.then(link(1, 1)).then(publish(1, Normal)).then(count(Normal)).then(glance(LookAtTheListOnly))
      .expect(invariant).then(lookAgain(LookAtTheListOnly))
      .expect(not(noHiddenMessage) and isAt(1, Buffered, 1))

  // The envelope moves from the front to the buffer behind the look.
  run lookAtTheBufferFirstTest =
    init.then(link(1, 1)).then(publish(1, Normal)).then(glance(LookAtTheBufferFirst)).then(count(Normal))
      .expect(invariant).then(lookAgain(LookAtTheBufferFirst))
      .expect(not(noHiddenMessage) and isAt(1, Buffered, 1))
}
