// spec-kind: interface
// The ignore filter of TestActor (crates/fraktor-testkit/src/test_kit/test_actor.rs).
//
// Pekko v2.0.0 keeps the filter in the test actor (TestKit.scala:122) and
// changes it with the SetIgnore message (127, 212), so a new filter applies
// from its place in the mailbox on. The filter runs inside the actor (140),
// so it may itself install a filter or send to the same test actor: both only
// append to the mailbox.
//
// Every action is one call from the test thread while no other thread
// handles a message: the call appends its item and handles the mailbox until
// it is empty. The Reentrant filter keeps every message and, for a message
// other than ECHO, sends ECHO to the same test actor and then installs
// DropAll. ECHO is therefore judged by Reentrant, which keeps it.
module test_actor_ignore {
  type Filter = NoFilter | DropEven | DropAll | Reentrant
  type Item = Received(int) | SetIgnore(Filter)
  type Actor = { ignore: Filter, queue: List[int], pending: List[Item] }

  pure val ECHO = 0
  pure val MESSAGES = 1.to(4)
  pure val FILTERS = Set(NoFilter, DropEven, DropAll, Reentrant)

  var ignore: Filter
  var queue: List[int]

  pure def drops(f: Filter, m: int): bool = match f {
    | NoFilter => false
    | DropEven => m % 2 == 0
    | DropAll => true
    | Reentrant => false
  }

  // What the filter appends to the mailbox while it judges m.
  pure def sentByFilter(f: Filter, m: int): List[Item] = match f {
    | Reentrant => if (m != ECHO) [Received(ECHO), SetIgnore(DropAll)] else []
    | _ => []
  }

  // The filter once it has judged m: a filter it installs waits in the mailbox.
  pure def filterAfter(f: Filter, m: int): Filter = f

  pure def handleNext(a: Actor): Actor =
    if (a.pending.length() == 0) a
    else match a.pending.head() {
      | Received(m) => {
        ignore: filterAfter(a.ignore, m),
        queue: if (drops(a.ignore, m)) a.queue else a.queue.append(m),
        pending: a.pending.tail().concat(sentByFilter(a.ignore, m)),
      }
      | SetIgnore(f) => { ...a, ignore: f, pending: a.pending.tail() }
    }

  // Three items at most follow one call, so five passes empty the mailbox.
  pure def drain(a: Actor): Actor = 1.to(5).fold(a, (acc, _) => handleNext(acc))

  action deliver(entry: Item): bool = {
    val after = drain({ ignore: ignore, queue: queue, pending: [entry] })
    all {
      ignore' = after.ignore,
      queue' = after.queue,
    }
  }

  action init = all {
    ignore' = NoFilter,
    queue' = [],
  }

  action send = {
    nondet m = MESSAGES.oneOf()
    all {
      queue.length() < 8,
      deliver(Received(m)),
    }
  }

  action setIgnore = {
    nondet f = FILTERS.oneOf()
    deliver(SetIgnore(f))
  }

  action step = any { send, setIgnore }

  // ECHO is queued only right after the message whose filter sent it.
  val echoFollowsItsTrigger = queue.indices().forall(i =>
    queue[i] == ECHO implies (i > 0 and queue[i - 1] != ECHO)
  )
  val invariant = and {
    echoFollowsItsTrigger,
    queue.foldl(true, (ok, m) => ok and (m == ECHO or MESSAGES.contains(m))),
  }

  run reentrantFilterJudgesItsEchoTest =
    init.then(deliver(SetIgnore(Reentrant))).then(deliver(Received(1)))
      .expect(queue == [1, ECHO] and ignore == DropAll)

  run installedFilterDropsTheNextMessageTest =
    init.then(deliver(SetIgnore(Reentrant))).then(deliver(Received(1))).then(deliver(Received(2)))
      .expect(queue == [1, ECHO])

  run dropEvenKeepsOddTest =
    init.then(deliver(SetIgnore(DropEven))).then(deliver(Received(2))).then(deliver(Received(3)))
      .expect(queue == [3])
}
