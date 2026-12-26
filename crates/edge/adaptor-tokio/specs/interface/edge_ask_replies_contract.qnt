// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Which ask a message of the edge device answers, both at the actor of `TokioEdgeGateway` and at a
// proxy of `TokioEdgeHub`, under `EdgeProfile::constrained` and `EdgeOfflinePolicy::DropOldest`.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module. An ask in Pekko has a
// reply address of its own, so a reply cannot reach another ask
// (`actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:591-613`), and a reply that comes
// after the timeout goes to dead letters (`AskSupport.scala:615-630`). The wire of the edge protocol has
// no reply address. The device answers the asks of one actor in the order in which it got them, and the
// gateway keeps the two promises of Pekko from that order alone.
//
// The promises:
// - `everyAnswerReachesItsAsk`. An answer reaches the ask that it answers, or nobody if that ask has
//   timed out. It is then a dead letter.
// - `onlyOtherMessagesReachTheReceiver`. The receiver gets the messages that answer nothing, and no answer.
//
// What the wire cannot tell, so that the promises need the device to keep to it:
// - A device that never answers an ask holds up the later asks of the same actor until it opens another
//   connection.
// - Messages may be lost with a connection. After that, the gateway cannot tell whether the device still
//   owes an answer. It then waits for the answers of the asks that still run, and gives up those that
//   have timed out. The device of the model comes back in one of the two ways that suit this: with all
//   that it owes if no such ask has timed out (`returns`), or having lost it if none still runs
//   (`restarts`).
//
// Variables:
// - `accepted`, `queued` -> how many messages the gateway has accepted, and how many of them wait. The
//   queue holds the messages accepted last. Messages are numbered from zero.
// - `connection`         -> number of the first message that did not leave the queue before the current
//   connection
// - `asks`               -> `waiting` tells that the gateway keeps the ask, and `owed` that the device has
//   got it and will answer it
// - `answers`            -> the ask whose answer an ask has got, or zero
// - `strays`             -> messages of the device that have reached the receiver
// - `lost`               -> dead letters: evicted messages, and answers of asks that have timed out
//
// Action-to-production mapping, for the gateway and the hub alike:
// - `ask`         -> an ask whose reply is awaited
// - `askInVain`   -> an ask whose timeout has passed before the next step. When it passes after the
//                    message has left the queue, or while it waits there, makes no difference later
// - `tellSome`    -> `n` messages for another actor of the device, which it does not answer
// - `grantSome`   -> a `CreditGrant` frame of the device, which lets messages that wait leave
// - `answerNext`  -> the device answers the oldest message that it got for an actor
// - `deviceTells` -> the device sends a message that answers nothing
// - `returns`, `restarts` -> the device greets the gateway over another connection
//
// The Lean theorems over `EdgeAskSequence` translate `leftQueue`, `evictedNumber`, and `expectsAnswer`.
module edge_ask_replies {
  pure val CAPACITY = 8
  pure val MAX_ASKS = 4
  pure val SLOTS = 1.to(MAX_ASKS)
  pure val ACTORS = Set(1, 2)

  type Ask = { number: int, target: int, ended: bool, waiting: bool, owed: bool }
  pure val NO_ASK: Ask = { number: -1, target: 0, ended: false, waiting: false, owed: false }

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var accepted: int
  var queued: int
  var credits: int
  var connection: int
  var asked: int
  var asks: int -> Ask
  var told: int
  var answers: int -> int
  var strays: int
  var lost: int

  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b

  // How many messages have left the queue. They are the ones with a lower number.
  pure def leftQueue(allAccepted: int, inQueue: int): int = max(0, allAccepted - inQueue)

  // The message that has just been evicted from a queue that holds `inQueue` messages again, or -1.
  pure def evictedNumber(allAccepted: int, inQueue: int): int = leftQueue(allAccepted, inQueue) - 1

  // Whether the ask with this number can get the next answer of its actor.
  pure def expectsAnswer(number: int, sent: int, ended: bool, first: int): bool =
    number < sent and (not(ended) or number >= first)

  // The lowest slot, which has the lowest number, or zero.
  pure def oldest(slots: Set[int]): int =
    slots.fold(0, (found, slot) => if (found == 0 or slot < found) slot else found)

  pure def newest(slots: Set[int]): int =
    slots.fold(0, (found, slot) => if (slot > found) slot else found)

  val sent = leftQueue(accepted, queued)

  // Slots of the asks that the next message of `actor` can answer.
  def candidates(actor: int): Set[int] = SLOTS.filter(slot => {
    val a = asks.get(slot)
    and {
      a.waiting,
      a.target == actor or mutant == "mixesUpActors",
      if (mutant == "skipsEndedAsks") a.number < sent and not(a.ended)
      else if (mutant == "answersUnsentAsks") expectsAnswer(a.number, accepted, a.ended, connection)
      else expectsAnswer(a.number, sent, a.ended, connection),
    }
  })

  def answeredBy(actor: int): int =
    if (mutant == "answersTheNewest") newest(candidates(actor)) else oldest(candidates(actor))

  def owedBy(actor: int): Set[int] = SLOTS.filter(slot => asks.get(slot).owed and asks.get(slot).target == actor)

  action start(rule: str, granted: int): bool = all {
    mutant' = rule,
    accepted' = 0,
    queued' = 0,
    credits' = granted,
    connection' = 0,
    asked' = 0,
    asks' = SLOTS.mapBy(_ => NO_ASK),
    told' = 0,
    answers' = SLOTS.mapBy(_ => 0),
    strays' = 0,
    lost' = 0,
  }

  action initWith(rule: str): bool = {
    nondet granted = Set(0, 1, CAPACITY).oneOf()
    start(rule, granted)
  }

  action init = initWith("none")
  action initSkipsEndedAsks = initWith("skipsEndedAsks")
  action initAnswersUnsentAsks = initWith("answersUnsentAsks")
  action initKeepsEvictedAsks = initWith("keepsEvictedAsks")
  action initHoldsPlacesAcrossConnections = initWith("holdsPlacesAcrossConnections")
  action initMixesUpActors = initWith("mixesUpActors")
  action initAnswersTheNewest = initWith("answersTheNewest")

  // The device gets the messages from number `from` up to, but not including, `until`.
  def withSent(before: int -> Ask, from: int, until: int): int -> Ask =
    SLOTS.mapBy(slot => {
      val a = before.get(slot)
      { ...a, owed: a.owed or (from <= a.number and a.number < until) }
    })

  action keepDevice = all {
    mutant' = mutant,
    connection' = connection,
    told' = told,
    answers' = answers,
    strays' = strays,
  }

  action accept(actor: int, inVain: bool): bool = {
    val leaves = queued == 0 and credits > 0
    val evicts = not(leaves) and queued == CAPACITY
    val held = if (leaves or evicts) queued else queued + 1
    val gone = if (evicts and mutant != "keepsEvictedAsks") evictedNumber(accepted + 1, held) else -1
    val added: Ask = { number: accepted, target: actor, ended: inVain, waiting: true, owed: leaves }
    all {
      asked < MAX_ASKS,
      accepted' = accepted + 1,
      queued' = held,
      credits' = if (leaves) credits - 1 else credits,
      asked' = asked + 1,
      asks' = SLOTS.mapBy(slot => {
        val a = asks.get(slot)
        if (slot == asked + 1) added
        else if (a.number == gone) { ...a, waiting: false }
        else a
      }),
      lost' = if (evicts) lost + 1 else lost,
      keepDevice,
    }
  }

  action ask = {
    nondet actor = ACTORS.oneOf()
    accept(actor, false)
  }

  action askInVain = {
    nondet actor = ACTORS.oneOf()
    accept(actor, true)
  }

  // No more messages are sent at once and evicted by the same step, so the evicted ones waited before.
  action tellSome = {
    nondet n = 1.to(CAPACITY).oneOf()
    val leaving = if (queued == 0) min(n, credits) else 0
    val evicted = max(0, queued + n - leaving - CAPACITY)
    all {
      accepted' = accepted + n,
      queued' = queued + n - leaving - evicted,
      credits' = credits - leaving,
      asked' = asked,
      asks' = SLOTS.mapBy(slot => {
        val a = asks.get(slot)
        val goes = sent <= a.number and a.number < sent + evicted
        if (goes and mutant != "keepsEvictedAsks") { ...a, waiting: false } else a
      }),
      lost' = lost + evicted,
      keepDevice,
    }
  }

  action grantSome = {
    nondet n = 1.to(CAPACITY).oneOf()
    val granted = min(CAPACITY, credits + n)
    val leaving = min(queued, granted)
    all {
      accepted' = accepted,
      queued' = queued - leaving,
      credits' = granted - leaving,
      asked' = asked,
      asks' = withSent(asks, sent, sent + leaving),
      lost' = lost,
      keepDevice,
    }
  }

  action keepQueue = all {
    mutant' = mutant,
    accepted' = accepted,
    queued' = queued,
    credits' = credits,
    connection' = connection,
    asked' = asked,
  }

  action answer(actor: int): bool = {
    val question = oldest(owedBy(actor))
    val found = answeredBy(actor)
    val late = if (found == 0) false else asks.get(found).ended
    all {
      question != 0,
      keepQueue,
      asks' = SLOTS.mapBy(slot => {
        val a = asks.get(slot)
        { ...a, owed: a.owed and slot != question, waiting: a.waiting and slot != found }
      }),
      told' = told,
      answers' = SLOTS.mapBy(slot => if (slot == found and not(late)) question else answers.get(slot)),
      strays' = if (found == 0) strays + 1 else strays,
      lost' = if (late) lost + 1 else lost,
    }
  }

  action answerNext = {
    nondet actor = ACTORS.oneOf()
    answer(actor)
  }

  // Zero in `answers` is no answer, so an ask that gets this message shows it as -1.
  action deviceTells = {
    nondet actor = ACTORS.oneOf()
    val found = answeredBy(actor)
    val late = if (found == 0) false else asks.get(found).ended
    all {
      owedBy(actor) == Set(),
      keepQueue,
      asks' = SLOTS.mapBy(slot => {
        val a = asks.get(slot)
        { ...a, waiting: a.waiting and slot != found }
      }),
      told' = told + 1,
      answers' = SLOTS.mapBy(slot => if (slot == found and not(late)) -1 else answers.get(slot)),
      strays' = if (found == 0) strays + 1 else strays,
      lost' = if (late) lost + 1 else lost,
    }
  }

  // The messages that wait leave over the new connection.
  action connectAgain(forgets: bool, granted: int): bool = {
    val leaving = min(queued, granted)
    val kept = SLOTS.mapBy(slot => {
      val a = asks.get(slot)
      { ...a, owed: a.owed and not(forgets) }
    })
    all {
      mutant' = mutant,
      accepted' = accepted,
      queued' = queued - leaving,
      credits' = granted - leaving,
      connection' = if (mutant == "holdsPlacesAcrossConnections") connection else sent,
      asked' = asked,
      asks' = withSent(kept, sent, sent + leaving),
      told' = told,
      answers' = answers,
      strays' = strays,
      lost' = lost,
    }
  }

  action returns = {
    nondet granted = Set(0, 1, CAPACITY).oneOf()
    all {
      SLOTS.forall(slot => asks.get(slot).owed implies not(asks.get(slot).ended)),
      connectAgain(false, granted),
    }
  }

  action restarts = {
    nondet granted = Set(0, 1, CAPACITY).oneOf()
    all {
      SLOTS.forall(slot => asks.get(slot).owed implies asks.get(slot).ended),
      connectAgain(true, granted),
    }
  }

  action step = any {
    ask,
    askInVain,
    tellSome,
    grantSome,
    answerNext,
    deviceTells,
    returns,
    restarts,
  }

  val everyAnswerReachesItsAsk = SLOTS.forall(slot => and {
    answers.get(slot) == 0 or answers.get(slot) == slot,
    asks.get(slot).ended implies answers.get(slot) == 0,
  })

  val onlyOtherMessagesReachTheReceiver = strays == told

  // The gateway keeps an ask that runs for as long as the device owes its answer.
  val noOwedAskIsForgotten = SLOTS.forall(slot => asks.get(slot).owed implies asks.get(slot).waiting)

  val queueStaysBounded = 0 <= queued and queued <= CAPACITY

  val invariant = and {
    everyAnswerReachesItsAsk,
    onlyOtherMessagesReachTheReceiver,
    noOwedAskIsForgotten,
    queueStaysBounded,
  }

  run lateAnswerIsLostTest = start("none", CAPACITY)
    .then(accept(1, true))
    .then(accept(1, false))
    .then(answer(1))
    .expect(lost == 1 and answers.get(2) == 0)
    .then(answer(1))
    .expect(answers.get(2) == 2 and strays == 0)

  run restartedDeviceAnswersTheNextAskTest = start("none", CAPACITY)
    .then(accept(1, true))
    .then(connectAgain(true, CAPACITY))
    .then(accept(1, false))
    .then(answer(1))
    .expect(lost == 0 and answers.get(2) == 2)

  run askThatWaitedIsAnsweredOverTheNextConnectionTest = start("none", 0)
    .then(accept(1, true))
    .then(accept(2, false))
    .expect(queued == 2)
    .then(connectAgain(false, CAPACITY))
    .then(answer(2))
    .then(answer(1))
    .expect(answers.get(2) == 2 and lost == 1)
}
