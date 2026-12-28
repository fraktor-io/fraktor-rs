// spec-kind: interface
// How the kernel actor of a typed behavior handles an input (#2321), from
// Pekko v2.0.0 only:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala`
//   (`aroundReceive` lines 87-127, `next` lines 168-184)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala`
//   (`canonicalize` lines 194-202: `same` and `unhandled` return `current`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala`
//   (`loggingContext` lines 162-173: the logger is made the first time it is
//   asked for; `setLoggerName` lines 184-187 makes it first)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala`
//   (`tell` lines 35-37: a child's reference puts the message in its mailbox)
//
// The actor runs one behavior at a time, named by `behaviorVersion`. Each
// message action is one input the actor takes from its mailbox:
// - `messageSame` / `messageUnhandled`: the behavior returns `same` or
//   `unhandled`; the actor keeps it (`unhandled` also publishes an
//   `UnhandledMessage`).
// - `messageReplace` / `messageDeferred`: the behavior returns another
//   behavior, or a deferred one the actor builds; either replaces it.
// - `signalBehindMessage`: a timer sends the actor a supervisor signal while a
//   message waits. The actor takes both from its mailbox in the order in which
//   they came (`ActorAdapter.scala:117-118`: a signal is one more message).
// - `setLoggerName` / `logInfo`: the logger is made on first use and keeps a
//   name set before that use. Whether the logger exists is not observable
//   through the public API, so only the name it reports is checked.
// - The partial receiver shares the event stream. Each delivery ends at
//   publication or successful handling. The adapter runs synchronously,
//   publication does not depend on Drop, and the replay reads the event
//   after publication without nesting a second borrow.
// - `tellChild`: a message sent to a spawned child reaches the child.
//
// Deliberate differences: none in the behavior. The model leaves out when the
// logger is made, because the public API does not show it.
//
// Rust-specific abnormal transitions checked for this model (#2254):
// - in-flight: the signal waits in the mailbox behind the message
//   (`signalBehindMessage`).
// - un-run `Drop`: a signal that is dropped with the mailbox is not
//   handled; nothing here depends on it (the actor stops with it).
// - re-entry: a behavior that sends to itself only enqueues; the actor
//   handles the message in a later input (`signalBehindMessage` sends `M`
//   from inside the handler).
//
// Check size: every action is reachable from `init`; `max_steps = 6` in
// `quint-verify/typed_actor_adapter_receive.json`.
module typed_actor_adapter_receive {
  // A rule that is broken on purpose, or "none".
  var broken: str
  // The version of the behavior the actor runs.
  var behaviorVersion: int
  // The version of the behavior that handled the last message (0 = none yet).
  var lastHandledBy: int
  // The kind of the behavior the last message returned ("" = none yet).
  var lastResult: str
  // The order the last `signalBehindMessage` handled its inputs in.
  var lastOrder: str
  var unhandledCount: int
  var delivery: str
  var payload: str
  var loggerName: str
  // The logger name of the last log event published since the last
  // `setLoggerName` ("" = none yet).
  var lastLogger: str
  var loggerMade: bool
  var customNameSet: bool
  var childSent: int
  var childDelivered: int

  // The kinds of behavior (`BehaviorTags`).
  pure val Tags = Set(
    "extensible", "intercepted", "deferred", "empty", "ignore", "unhandled", "same", "stopped", "failed"
  )

  // One match of `Behavior.canonicalize`: `same` and `unhandled` resolve to
  // the current behavior, a deferred one is built and resolved again, and any
  // other behavior resolves to itself.
  pure def canonicalStep(tag: str): str =
    if (tag == "same" or tag == "unhandled") "returnCurrent"
    else if (tag == "deferred") "expand"
    else "returnSelf"

  // `ActorAdapter.next` with `canonicalize` folded in: `unhandled` keeps the
  // behavior and reports the input, a failed behavior fails the actor,
  // `stopped` stops it, and every other behavior goes through `canonicalize`.
  pure def nextStep(tag: str): str =
    if (tag == "unhandled") "unhandled"
    else if (tag == "failed") "fail"
    else if (tag == "stopped") "stop"
    else if (canonicalStep(tag) == "returnCurrent") "keepCurrent"
    else if (canonicalStep(tag) == "expand") "resolve"
    else "replace"

  // The step the actor takes for each kind, written out on its own so that a
  // change to `nextStep` that moves a kind to another step breaks
  // `nextStepAgreesWithCanonicalize` (`ActorAdapter.next`).
  pure val ExpectedStep = Map(
    "extensible" -> "replace",
    "intercepted" -> "replace",
    "deferred" -> "resolve",
    "empty" -> "replace",
    "ignore" -> "replace",
    "unhandled" -> "unhandled",
    "same" -> "keepCurrent",
    "stopped" -> "stop",
    "failed" -> "fail"
  )

  // The kind of the behavior a message action returns.
  pure def tagOf(result: str): str =
    if (result == "replace") "extensible" else result

  // Whether the actor keeps the behavior it runs.
  pure def keepsCurrent(result: str): bool =
    val step = nextStep(tagOf(result))
    step == "keepCurrent" or step == "unhandled"

  pure def nextVersion(version: int, result: str): int =
    if (keepsCurrent(result)) version else version + 1

  // Whether the broken rule replaces the behavior on `result`.
  pure def wronglyReplaces(rule: str, result: str): bool =
    (rule == "sameReplaces" and result == "same") or (rule == "unhandledReplaces" and result == "unhandled")

  action start(rule: str): bool = all {
    broken' = rule,
    behaviorVersion' = 1,
    lastHandledBy' = 0,
    lastResult' = "",
    lastOrder' = "",
    unhandledCount' = 0,
    delivery' = "",
    payload' = "none",
    loggerName' = "default",
    lastLogger' = "",
    loggerMade' = false,
    customNameSet' = false,
    childSent' = 0,
    childDelivered' = 0,
  }

  action init = start("none")

  // A declined message loses its payload.
  action initEmptyDecline = start("emptyDecline")

  // The signals of the timers overtake the messages that wait.
  action initSignalsFirst = start("signalsFirst")

  // `same` moves the actor on instead of keeping its behavior.
  action initSameReplaces = start("sameReplaces")

  // `unhandled` moves the actor on instead of keeping its behavior.
  action initUnhandledReplaces = start("unhandledReplaces")

  // The logger made on first use drops a name set before that use.
  action initLoggerDropsName = start("loggerDropsName")

  // The reference `spawn` returns loses the messages of the child.
  action initChildLosesMessages = start("childLosesMessages")

  action handle(result: str): bool = all {
    broken' = broken,
    behaviorVersion' = if (wronglyReplaces(broken, result)) behaviorVersion + 1 else nextVersion(behaviorVersion, result),
    lastHandledBy' = behaviorVersion,
    lastResult' = result,
    lastOrder' = lastOrder,
    unhandledCount' = if (result == "unhandled") unhandledCount + 1 else unhandledCount,
    delivery' = if (result == "unhandled") "consumed" else "handled",
    payload' = if (result == "unhandled") "empty" else "none",
    loggerName' = loggerName,
    lastLogger' = lastLogger,
    loggerMade' = loggerMade,
    customNameSet' = customNameSet,
    childSent' = childSent,
    childDelivered' = childDelivered,
  }

  action messageSame = handle("same")

  action messageUnhandled = handle("unhandled")

  action messageReplace = handle("replace")

  action messageDeferred = handle("deferred")

  action signalBehindMessage = all {
    broken' = broken,
    behaviorVersion' = behaviorVersion,
    lastHandledBy' = behaviorVersion,
    lastResult' = "same",
    lastOrder' = if (broken == "signalsFirst") "signal,message" else "message,signal",
    unhandledCount' = unhandledCount,
    delivery' = delivery,
    payload' = payload,
    loggerName' = loggerName,
    lastLogger' = lastLogger,
    loggerMade' = loggerMade,
    customNameSet' = customNameSet,
    childSent' = childSent,
    childDelivered' = childDelivered,
  }

  action setLoggerName = all {
    broken' = broken,
    behaviorVersion' = behaviorVersion,
    lastHandledBy' = lastHandledBy,
    lastResult' = lastResult,
    lastOrder' = lastOrder,
    unhandledCount' = unhandledCount,
    delivery' = delivery,
    payload' = payload,
    loggerName' = if (loggerMade or broken != "loggerDropsName") "custom" else loggerName,
    lastLogger' = "",
    loggerMade' = true,
    customNameSet' = true,
    childSent' = childSent,
    childDelivered' = childDelivered,
  }

  action logInfo = all {
    broken' = broken,
    behaviorVersion' = behaviorVersion,
    lastHandledBy' = lastHandledBy,
    lastResult' = lastResult,
    lastOrder' = lastOrder,
    unhandledCount' = unhandledCount,
    delivery' = delivery,
    payload' = payload,
    loggerName' = loggerName,
    lastLogger' = loggerName,
    loggerMade' = true,
    customNameSet' = customNameSet,
    childSent' = childSent,
    childDelivered' = childDelivered,
  }

  action tellChild = all {
    broken' = broken,
    behaviorVersion' = behaviorVersion,
    lastHandledBy' = lastHandledBy,
    lastResult' = lastResult,
    lastOrder' = lastOrder,
    unhandledCount' = unhandledCount,
    delivery' = delivery,
    payload' = payload,
    loggerName' = loggerName,
    lastLogger' = lastLogger,
    loggerMade' = loggerMade,
    customNameSet' = customNameSet,
    childSent' = childSent + 1,
    childDelivered' = if (broken != "childLosesMessages") childDelivered + 1 else childDelivered,
  }

  action deliver(kind: str, value: str): bool = all {
    delivery' = kind,
    payload' = if (kind == "handled") "none"
      else if (kind == "consumed" or broken == "emptyDecline") "empty"
      else value,
    unhandledCount' = if (kind == "handled") unhandledCount else unhandledCount + 1,
    broken' = broken,
    behaviorVersion' = behaviorVersion,
    lastHandledBy' = lastHandledBy,
    lastResult' = lastResult,
    lastOrder' = lastOrder,
    loggerName' = loggerName,
    lastLogger' = lastLogger,
    loggerMade' = loggerMade,
    customNameSet' = customNameSet,
    childSent' = childSent,
    childDelivered' = childDelivered,
  }

  action handleErased = deliver("handled", "handle")
  action consumeErased = deliver("consumed", "consume")
  action declineUpcast = deliver("upcast", "upcast:41")
  action declineAdapter = deliver("adapter", "adapted:42")

  action step = any {
    handleErased,
    consumeErased,
    declineUpcast,
    declineAdapter,
    messageSame,
    messageUnhandled,
    messageReplace,
    messageDeferred,
    signalBehindMessage,
    setLoggerName,
    logInfo,
    tellChild,
  }

  // `same` and `unhandled` leave the behavior as it is; any other result
  // moves on to the next one.
  val sameAndUnhandledKeepBehavior =
    lastHandledBy == 0
      or (keepsCurrent(lastResult) and behaviorVersion == lastHandledBy)
      or (not(keepsCurrent(lastResult)) and behaviorVersion == lastHandledBy + 1)

  // The actor takes its inputs in the order in which they came.
  val signalsWaitBehindMessages = lastOrder != "signal,message"

  // A name set before the first log stays on the logger made for it, and on
  // every log after it.
  val loggerNameSurvivesFirstUse = not(customNameSet) or lastLogger == "" or lastLogger == "custom"

  val childReceivesEveryMessage = childDelivered == childSent

  // What the actor does with a returned behavior is what `canonicalize` does
  // with it: keeping the current behavior is `returnCurrent`, building a
  // deferred one is `expand`, and replacing is `returnSelf`; a stopped or
  // failed behavior stops or fails the actor, and no other kind does.
  val nextStepAgreesWithCanonicalize = Tags.forall(tag => all {
    nextStep(tag) == ExpectedStep.get(tag),
    (nextStep(tag) == "keepCurrent" or nextStep(tag) == "unhandled") implies canonicalStep(tag) == "returnCurrent",
    nextStep(tag) == "resolve" implies canonicalStep(tag) == "expand",
    nextStep(tag) == "replace" implies canonicalStep(tag) == "returnSelf",
    (nextStep(tag) == "stop") iff (tag == "stopped"),
    (nextStep(tag) == "fail") iff (tag == "failed"),
  })

  val declinedPayloadPreserved = all {
    (delivery == "handled") implies payload == "none",
    (delivery == "consumed") implies payload == "empty",
    (delivery == "upcast") implies payload == "upcast:41",
    (delivery == "adapter") implies payload == "adapted:42",
  }

  val invariant =
    declinedPayloadPreserved
      and sameAndUnhandledKeepBehavior
      and signalsWaitBehindMessages
      and loggerNameSurvivesFirstUse
      and childReceivesEveryMessage
      and nextStepAgreesWithCanonicalize

  run erasedPayloadTest =
    init
      .then(handleErased)
      .expect(unhandledCount == 0 and invariant)
      .then(consumeErased)
      .expect(unhandledCount == 1 and invariant)
      .then(declineUpcast)
      .expect(unhandledCount == 2 and invariant)
      .then(declineAdapter)
      .expect(unhandledCount == 3 and invariant)
      .then(handleErased)
      .expect(unhandledCount == 3 and invariant)

  run sameKeepsTheBehaviorTest =
    init
      .then(messageSame)
      .then(messageSame)
      .then(messageReplace)
      .then(messageSame)
      .expect(behaviorVersion == 2 and lastHandledBy == 2 and invariant)

  run unhandledKeepsTheBehaviorTest =
    init
      .then(messageUnhandled)
      .then(messageSame)
      .expect(behaviorVersion == 1 and unhandledCount == 1 and lastHandledBy == 1 and invariant)

  run deferredIsBuiltTest =
    init
      .then(messageDeferred)
      .then(messageSame)
      .expect(behaviorVersion == 2 and lastHandledBy == 2 and invariant)

  run signalBehindTheMessageTest =
    init
      .then(signalBehindMessage)
      .then(messageSame)
      .expect(lastOrder == "message,signal" and behaviorVersion == 1 and invariant)

  run loggerNameBeforeFirstLogTest =
    init
      .then(setLoggerName)
      .then(logInfo)
      .then(messageSame)
      .expect(lastLogger == "custom" and invariant)

  run defaultLoggerTest =
    init
      .then(messageSame)
      .then(logInfo)
      .expect(lastLogger == "default" and invariant)

  run childReceivesTest =
    init
      .then(tellChild)
      .then(tellChild)
      .expect(childDelivered == 2 and invariant)

  run emptyDeclineTest =
    initEmptyDecline.then(declineUpcast).expect(not(declinedPayloadPreserved))

  run signalsFirstTest =
    initSignalsFirst.then(signalBehindMessage).expect(not(signalsWaitBehindMessages))

  run sameReplacesTest =
    initSameReplaces.then(messageSame).expect(not(sameAndUnhandledKeepBehavior))

  run unhandledReplacesTest =
    initUnhandledReplaces.then(messageUnhandled).expect(not(sameAndUnhandledKeepBehavior))

  run loggerDropsNameTest =
    initLoggerDropsName.then(setLoggerName).then(logInfo).expect(not(loggerNameSurvivesFirstUse))

  run childLosesMessagesTest =
    initChildLosesMessages.then(tellChild).expect(not(childReceivesEveryMessage))
}
