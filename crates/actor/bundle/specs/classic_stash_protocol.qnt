// spec-kind: interface
// Pekko v2.0.0 ActorWithStashSpec.scala:30-45,62-77,121-139.
// One batch enters the mailbox before its first delivery. Each receive is
// atomic from the next delivery's perspective: unstashAll queues work and the
// behaviour changes before it runs. There are no user callbacks during the
// queue transfer, deferred resends, or observable payload drops in these runs.
module classic_stash_protocol {
  type Delivery = { mode: str, text: str }

  pure def received(mode: str, text: str): Delivery = { mode: mode, text: text }

  pure val Greetings = ["bye", "hello"]
  pure val Protocol = ["open", "write", "open", "close", "write", "close", "done"]
  pure val GreetingDeliveries = [
    received("greeting", "bye"), received("greeting", "hello"), received("greeted", "bye"),
  ]
  pure val ProtocolDeliveries = [
    received("closed", "open"), received("open", "write"), received("open", "open"),
    received("open", "close"), received("closed", "open"), received("open", "write"),
    received("open", "close"), received("closed", "done"),
  ]

  var queued: List[str]
  var stashed: List[str]
  var mode: str
  var scenario: str
  var history: List[Delivery]

  action init = all {
    queued' = [],
    stashed' = [],
    mode' = "idle",
    scenario' = "idle",
    history' = [],
  }

  action begin(inputs: List[str], initial: str): bool = all {
    scenario == "idle",
    queued' = inputs,
    stashed' = [],
    mode' = initial,
    scenario' = initial,
    history' = [],
  }

  action sendGreetings = begin(Greetings, "greeting")
  action sendProtocol = begin(Protocol, "closed")

  action receiveNext(bug: str): bool = {
    val text = if (queued.length() == 0) "" else queued.head()
    val rest = if (queued.length() == 0) [] else queued.tail()
    val greet = mode == "greeting" and text == "hello"
    val open = mode == "closed" and text == "open"
    val close = mode == "open" and text == "close"
    val flush = greet or open or close
    val stash = not(flush or mode == "greeted" or (mode == "open" and text == "write")
      or (mode == "closed" and text == "done"))
    all {
      queued.length() > 0,
      queued' = if (not(flush)) rest
        else if (bug == "append") rest.concat(stashed) else stashed.concat(rest),
      stashed' = if (flush) [] else if (stash) stashed.append(text) else stashed,
      mode' = if (greet and bug != "stale") "greeted"
        else if (open) "open" else if (close) "closed" else mode,
      scenario' = scenario,
      history' = history.append(received(mode, text)),
    }
  }

  // A drained mailbox remains idle while the verifier advances its bound.
  action quiesce = all {
    scenario != "idle",
    queued.length() == 0,
    queued' = queued,
    stashed' = stashed,
    mode' = mode,
    scenario' = scenario,
    history' = history,
  }

  action step = any {
    sendGreetings,
    sendProtocol,
    receiveNext("none"),
    quiesce,
  }

  pure def follows(expected: List[Delivery], actual: List[Delivery], pending: List[str]): bool =
    actual == expected.slice(0, actual.length())
      and (pending.length() > 0 or actual == expected)

  val greetingSwitch = scenario != "greeting" or follows(GreetingDeliveries, history, queued)
  val protocolOrder = scenario != "closed" or follows(ProtocolDeliveries, history, queued)
  val invariant = greetingSwitch and protocolOrder

  run stashMessagesTest = init
    .then(sendGreetings)
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .expect(invariant and history == GreetingDeliveries)

  run supportProtocolsTest = init
    .then(sendProtocol)
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .then(receiveNext("none"))
    .expect(invariant and history == ProtocolDeliveries)

  run staleGreetingTest = init
    .then(sendGreetings)
    .then(receiveNext("stale"))
    .then(receiveNext("stale"))
    .then(receiveNext("stale"))
    .expect(not(greetingSwitch) and protocolOrder)

  run appendedProtocolTest = init
    .then(sendProtocol)
    .then(receiveNext("append"))
    .then(receiveNext("append"))
    .then(receiveNext("append"))
    .then(receiveNext("append"))
    .then(receiveNext("append"))
    .expect(greetingSwitch and not(protocolOrder))
}
