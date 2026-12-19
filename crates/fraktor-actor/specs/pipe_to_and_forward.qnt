// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// pipe_to_and_forward: Asynchronous Future pipeTo / pipeToSelection and
// multi-hop ActorRef.forward sender preservation model derived directly from
// Apache Pekko v2.0.0:
//   - actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala
//       (:30-53 PipeableFuture pipeTo / pipeToSelection / to)
//   - actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala
//       (:155 tell, :162 forward)
//   - actor-tests/src/test/scala/org/apache/pekko/pattern/PipeToSpec.scala (:27-105)
//   - actor-tests/src/test/scala/org/apache/pekko/actor/ForwardActorSpec.scala (:23-61)
//
// Design memo: docs/design/issue-1545-pipe-to-and-forward-qnt.md.
module pipe_to_and_forward {
  pure val NoSender: int = 0
  pure val OriginTell: int = 1
  pure val OriginAsk: int = 2
  pure val Forwarder1: int = 3
  pure val Forwarder2: int = 4
  pure val Forwarder3: int = 5
  pure val Replier: int = 6

  pure val LiveActorIds: Set[int] = Set(1, 2, 3, 4, 5, 6)
  pure val Forwarders: Set[int] = Set(3, 4, 5)
  pure val ValidSenders: Set[int] = Set(0, 1, 2)
  pure val TargetKinds: Set[str] = Set("ActorRef", "ActorSelection")

  pure val AllActionNames: Set[str] = Set(
    "start_pipe",
    "complete_pipe_success",
    "complete_pipe_failure",
    "send_tell_chain",
    "send_ask_chain",
    "forward_hop",
    "replier_reply",
    "stop_actor",
    "pipe_ask_reply"
  )

  type Delivery = {
    kind: str,    // "None" | "Value" | "StatusFailure" | "RawError"
    sender: int,
    target: int,
    via: str,     // "None" | "ActorRef" | "ActorSelection" | "Forward" | "AskPipe"
  }

  pure val EmptyDelivery: Delivery = {
    kind: "None",
    sender: NoSender,
    target: NoSender,
    via: "None",
  }

  // Liveness map for actors 1..6.
  var alive: int -> bool

  // In-flight PipeTo state.
  var pipePending: bool
  var pipeTargetKind: str
  var pipeSender: int

  // In-flight forward chain envelope (hop == 0 means no envelope in flight).
  var fwdHop: int
  var fwdSender: int
  var fwdOrigin: int

  // Observable outcomes.
  var lastDelivery: Delivery
  var deadLetters: int
  var lastDeadLetterSender: int
  var originTellReplies: int
  var askCompleted: bool

  // Ghost state for transition invariants.
  var lastOp: str
  var prePipeSender: int
  var prePipeTargetKind: str
  var preFwdHop: int
  var preFwdSender: int
  var preDeadLetters: int
  var preTargetAlive: bool
  var preReplyTargetAlive: bool
  var seenActions: Set[str]

  pure def nextHopOf(hop: int): int =
    if (hop == Forwarder1) Forwarder2
    else if (hop == Forwarder2) Forwarder3
    else if (hop == Forwarder3) Replier
    else 0

  action init: bool = all {
    alive' = LiveActorIds.mapBy(_ => true),
    pipePending' = false,
    pipeTargetKind' = "None",
    pipeSender' = NoSender,
    fwdHop' = 0,
    fwdSender' = NoSender,
    fwdOrigin' = NoSender,
    lastDelivery' = EmptyDelivery,
    deadLetters' = 0,
    lastDeadLetterSender' = NoSender,
    originTellReplies' = 0,
    askCompleted' = false,
    lastOp' = "init",
    prePipeSender' = NoSender,
    prePipeTargetKind' = "None",
    preFwdHop' = 0,
    preFwdSender' = NoSender,
    preDeadLetters' = 0,
    preTargetAlive' = true,
    preReplyTargetAlive' = true,
    seenActions' = Set(),
  }

  // PipeToSupport.scala:31-52 — register an async pipeTo / pipeToSelection with optional sender.
  action startPipe(targetKind: str, senderId: int): bool = all {
    not(pipePending),
    TargetKinds.contains(targetKind),
    ValidSenders.contains(senderId),
    alive' = alive,
    pipePending' = true,
    pipeTargetKind' = targetKind,
    pipeSender' = senderId,
    fwdHop' = fwdHop,
    fwdSender' = fwdSender,
    fwdOrigin' = fwdOrigin,
    lastDelivery' = lastDelivery,
    deadLetters' = deadLetters,
    lastDeadLetterSender' = lastDeadLetterSender,
    originTellReplies' = originTellReplies,
    askCompleted' = askCompleted,
    lastOp' = "start_pipe",
    prePipeSender' = senderId,
    prePipeTargetKind' = targetKind,
    preFwdHop' = fwdHop,
    preFwdSender' = fwdSender,
    preDeadLetters' = deadLetters,
    preTargetAlive' = alive.get(Replier),
    preReplyTargetAlive' = preReplyTargetAlive,
    seenActions' = seenActions.union(Set("start_pipe")),
  }

  // PipeToSupport.scala:33, 39 — Future completes with Success(r) -> recipient.tell(r, sender).
  action completePipeSuccessWith(bug: str): bool = {
    val targetLive = alive.get(Replier)
    val effectiveSender = if (bug == "pipe_drops_sender") NoSender else pipeSender
    val delivery =
      if (targetLive) { kind: "Value", sender: effectiveSender, target: Replier, via: pipeTargetKind }
      else EmptyDelivery
    all {
      pipePending,
      alive' = alive,
      pipePending' = false,
      pipeTargetKind' = "None",
      pipeSender' = NoSender,
      fwdHop' = fwdHop,
      fwdSender' = fwdSender,
      fwdOrigin' = fwdOrigin,
      lastDelivery' = delivery,
      deadLetters' = if (targetLive) deadLetters else deadLetters + 1,
      lastDeadLetterSender' = if (targetLive) lastDeadLetterSender else effectiveSender,
      originTellReplies' = originTellReplies,
      askCompleted' = askCompleted,
      lastOp' = "complete_pipe_success",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = fwdHop,
      preFwdSender' = fwdSender,
      preDeadLetters' = deadLetters,
      preTargetAlive' = targetLive,
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("complete_pipe_success")),
    }
  }

  // PipeToSupport.scala:34, 40 — Future completes with Failure(f) -> recipient.tell(Status.Failure(f), sender).
  action completePipeFailureWith(bug: str): bool = {
    val targetLive = alive.get(Replier)
    val effectiveSender = if (bug == "pipe_drops_sender") NoSender else pipeSender
    val kind =
      if (bug == "pipe_drops_failure") "None"
      else if (bug == "pipe_raw_failure") "RawError"
      else "StatusFailure"
    val delivery =
      if (targetLive and kind != "None") { kind: kind, sender: effectiveSender, target: Replier, via: pipeTargetKind }
      else EmptyDelivery
    val nextDl =
      if (not(targetLive) and kind != "None") deadLetters + 1
      else deadLetters
    all {
      pipePending,
      alive' = alive,
      pipePending' = false,
      pipeTargetKind' = "None",
      pipeSender' = NoSender,
      fwdHop' = fwdHop,
      fwdSender' = fwdSender,
      fwdOrigin' = fwdOrigin,
      lastDelivery' = delivery,
      deadLetters' = nextDl,
      lastDeadLetterSender' = if (not(targetLive) and kind != "None") effectiveSender else lastDeadLetterSender,
      originTellReplies' = originTellReplies,
      askCompleted' = askCompleted,
      lastOp' = "complete_pipe_failure",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = fwdHop,
      preFwdSender' = fwdSender,
      preDeadLetters' = deadLetters,
      preTargetAlive' = targetLive,
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("complete_pipe_failure")),
    }
  }

  // ForwardActorSpec.scala:45-54 — chain.tell(msg, replyTo).
  action sendTellChain(origin: int): bool = {
    val firstLive = alive.get(Forwarder1)
    all {
      fwdHop == 0,
      Set(NoSender, OriginTell).contains(origin),
      alive' = alive,
      pipePending' = pipePending,
      pipeTargetKind' = pipeTargetKind,
      pipeSender' = pipeSender,
      fwdHop' = if (firstLive) Forwarder1 else 0,
      fwdSender' = if (firstLive) origin else NoSender,
      fwdOrigin' = if (firstLive) origin else NoSender,
      lastDelivery' = lastDelivery,
      deadLetters' = if (firstLive) deadLetters else deadLetters + 1,
      lastDeadLetterSender' = if (firstLive) lastDeadLetterSender else origin,
      originTellReplies' = originTellReplies,
      askCompleted' = askCompleted,
      lastOp' = "send_tell_chain",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = 0,
      preFwdSender' = origin,
      preDeadLetters' = deadLetters,
      preTargetAlive' = firstLive,
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("send_tell_chain")),
    }
  }

  // ForwardActorSpec.scala:56-60 — chain.ask(msg) creates PromiseActorRef (OriginAsk) as sender.
  // An ask of a stopped first forwarder fails at once without a reply
  // handle; ask_start.qnt models it, so this action asks a live one only.
  action sendAskChain: bool = {
    all {
      fwdHop == 0,
      alive.get(OriginAsk),
      alive.get(Forwarder1),
      alive' = alive,
      pipePending' = pipePending,
      pipeTargetKind' = pipeTargetKind,
      pipeSender' = pipeSender,
      fwdHop' = Forwarder1,
      fwdSender' = OriginAsk,
      fwdOrigin' = OriginAsk,
      lastDelivery' = lastDelivery,
      deadLetters' = deadLetters,
      lastDeadLetterSender' = lastDeadLetterSender,
      originTellReplies' = originTellReplies,
      askCompleted' = false,
      lastOp' = "send_ask_chain",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = 0,
      preFwdSender' = OriginAsk,
      preDeadLetters' = deadLetters,
      preTargetAlive' = true,
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("send_ask_chain")),
    }
  }

  // ActorRef.scala:162 — forwardTo.forward(x) == forwardTo.tell(x, context.sender()).
  action forwardHopWith(bug: str): bool = {
    val nextHop = nextHopOf(fwdHop)
    val nextLive = alive.get(nextHop)
    val nextSender = if (bug == "forward_overwrites_sender") fwdHop else fwdSender
    all {
      Forwarders.contains(fwdHop),
      alive.get(fwdHop),
      alive' = alive,
      pipePending' = pipePending,
      pipeTargetKind' = pipeTargetKind,
      pipeSender' = pipeSender,
      fwdHop' = if (nextLive) nextHop else 0,
      fwdSender' = if (nextLive) nextSender else NoSender,
      fwdOrigin' = if (nextLive) fwdOrigin else NoSender,
      lastDelivery' = lastDelivery,
      deadLetters' = if (nextLive) deadLetters else deadLetters + 1,
      lastDeadLetterSender' = if (nextLive) lastDeadLetterSender else nextSender,
      originTellReplies' = originTellReplies,
      askCompleted' = askCompleted,
      lastOp' = "forward_hop",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = fwdHop,
      preFwdSender' = fwdSender,
      preDeadLetters' = deadLetters,
      preTargetAlive' = nextLive,
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("forward_hop")),
    }
  }

  // ForwardActorSpec.scala:28 — replier executes `sender() ! x`.
  action replierReply: bool = {
    val replyTarget = fwdSender
    val replyTargetLive = replyTarget != NoSender and alive.get(replyTarget)
    val delivery =
      if (replyTargetLive) { kind: "Value", sender: Replier, target: replyTarget, via: "Forward" }
      else EmptyDelivery
    all {
      fwdHop == Replier,
      alive.get(Replier),
      alive' = alive,
      pipePending' = pipePending,
      pipeTargetKind' = pipeTargetKind,
      pipeSender' = pipeSender,
      fwdHop' = 0,
      fwdSender' = NoSender,
      fwdOrigin' = NoSender,
      lastDelivery' = delivery,
      deadLetters' = if (replyTargetLive) deadLetters else deadLetters + 1,
      lastDeadLetterSender' = if (replyTargetLive) lastDeadLetterSender else Replier,
      originTellReplies' = if (replyTarget == OriginTell and replyTargetLive) originTellReplies + 1 else originTellReplies,
      askCompleted' = if (replyTarget == OriginAsk and replyTargetLive) true else askCompleted,
      lastOp' = "replier_reply",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = Replier,
      preFwdSender' = fwdSender,
      preDeadLetters' = deadLetters,
      preTargetAlive' = alive.get(Replier),
      preReplyTargetAlive' = replyTargetLive,
      seenActions' = seenActions.union(Set("replier_reply")),
    }
  }

  // Stop an actor (e.g. destination stops before Future completes or mid-forwarding).
  // The chain message waiting in the stopped actor's mailbox goes to the dead
  // letters with its sender (Mailbox.cleanUp sends the queued messages to
  // deadLetters; fraktor: `queued_to_dead_letters`), and the chain ends.
  action stopActor(id: int): bool = {
    val holdsChain = fwdHop != 0 and fwdHop == id
    all {
      LiveActorIds.contains(id),
      alive.get(id),
      alive' = alive.set(id, false),
      pipePending' = pipePending,
      pipeTargetKind' = pipeTargetKind,
      pipeSender' = pipeSender,
      fwdHop' = if (holdsChain) 0 else fwdHop,
      fwdSender' = if (holdsChain) NoSender else fwdSender,
      fwdOrigin' = if (holdsChain) NoSender else fwdOrigin,
      lastDelivery' = lastDelivery,
      deadLetters' = if (holdsChain) deadLetters + 1 else deadLetters,
      lastDeadLetterSender' = if (holdsChain) fwdSender else lastDeadLetterSender,
      originTellReplies' = originTellReplies,
      askCompleted' = askCompleted,
      lastOp' = "stop_actor",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = fwdHop,
      preFwdSender' = fwdSender,
      preDeadLetters' = deadLetters,
      preTargetAlive' = alive.get(Replier),
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("stop_actor")),
    }
  }

  // ForwardActorSpec.scala:56-59 — `chain.ask(ExpectedMessage).pipeTo(testActor)`:
  // the reply of the completed ask goes to the test actor (OriginTell) with no
  // sender (PipeToSupport.scala:31, `sender: ActorRef = Actor.noSender`).
  action pipeAskReply: bool = {
    val targetLive = alive.get(OriginTell)
    all {
      askCompleted,
      fwdHop == 0,
      alive' = alive,
      pipePending' = pipePending,
      pipeTargetKind' = pipeTargetKind,
      pipeSender' = pipeSender,
      fwdHop' = fwdHop,
      fwdSender' = fwdSender,
      fwdOrigin' = fwdOrigin,
      lastDelivery' =
        if (targetLive) { kind: "Value", sender: NoSender, target: OriginTell, via: "AskPipe" }
        else EmptyDelivery,
      deadLetters' = if (targetLive) deadLetters else deadLetters + 1,
      lastDeadLetterSender' = if (targetLive) lastDeadLetterSender else NoSender,
      originTellReplies' = if (targetLive) originTellReplies + 1 else originTellReplies,
      askCompleted' = askCompleted,
      lastOp' = "pipe_ask_reply",
      prePipeSender' = pipeSender,
      prePipeTargetKind' = pipeTargetKind,
      preFwdHop' = fwdHop,
      preFwdSender' = fwdSender,
      preDeadLetters' = deadLetters,
      preTargetAlive' = targetLive,
      preReplyTargetAlive' = preReplyTargetAlive,
      seenActions' = seenActions.union(Set("pipe_ask_reply")),
    }
  }

  action startPipeStep = {
    nondet kind = TargetKinds.oneOf()
    nondet s = ValidSenders.oneOf()
    startPipe(kind, s)
  }

  action sendTellChainStep = {
    nondet s = Set(NoSender, OriginTell).oneOf()
    sendTellChain(s)
  }

  action stopActorStep = {
    nondet id = LiveActorIds.oneOf()
    stopActor(id)
  }

  action step: bool = any {
    startPipeStep,
    completePipeSuccessWith("none"),
    completePipeFailureWith("none"),
    sendTellChainStep,
    sendAskChain,
    forwardHopWith("none"),
    replierReply,
    stopActorStep,
    pipeAskReply,
  }

  // --- Safety Invariants ---

  val validForwardHop: bool =
    Set(0, Forwarder1, Forwarder2, Forwarder3, Replier).contains(fwdHop)

  val pipeSuccessDeliversValueAndSender: bool =
    lastOp == "complete_pipe_success" implies (
      if (preTargetAlive)
        lastDelivery == { kind: "Value", sender: prePipeSender, target: Replier, via: prePipeTargetKind }
          and deadLetters == preDeadLetters
      else
        lastDelivery == EmptyDelivery
          and deadLetters == preDeadLetters + 1
          and lastDeadLetterSender == prePipeSender
    )

  val pipeFailureWrapsStatusFailureAndSender: bool =
    lastOp == "complete_pipe_failure" implies (
      if (preTargetAlive)
        lastDelivery == { kind: "StatusFailure", sender: prePipeSender, target: Replier, via: prePipeTargetKind }
          and deadLetters == preDeadLetters
      else
        lastDelivery == EmptyDelivery
          and deadLetters == preDeadLetters + 1
          and lastDeadLetterSender == prePipeSender
    )

  val forwardPreservesOriginalSender: bool =
    lastOp == "forward_hop" implies (
      if (preTargetAlive)
        fwdSender == preFwdSender and fwdSender == fwdOrigin and not(Forwarders.contains(fwdSender))
      else
        deadLetters == preDeadLetters + 1 and lastDeadLetterSender == preFwdSender
    )

  val replyReachesOriginalSender: bool =
    lastOp == "replier_reply" implies (
      if (preReplyTargetAlive)
        lastDelivery == { kind: "Value", sender: Replier, target: preFwdSender, via: "Forward" }
          and (preFwdSender == OriginAsk implies askCompleted)
      else
        deadLetters == preDeadLetters + 1 and lastDelivery == EmptyDelivery
    )

  // Only a live actor holds the chain message: stopping the holder sends the
  // message to the dead letters.
  val chainHolderAlive: bool =
    fwdHop != 0 implies alive.get(fwdHop)

  val stopDeadLettersChainMessage: bool =
    lastOp == "stop_actor" implies (
      if (preFwdHop != 0 and not(alive.get(preFwdHop)))
        fwdHop == 0 and deadLetters == preDeadLetters + 1 and lastDeadLetterSender == preFwdSender
      else
        fwdHop == preFwdHop and deadLetters == preDeadLetters
    )

  val askReplyPipedWithoutSender: bool =
    lastOp == "pipe_ask_reply" implies (
      if (preTargetAlive)
        lastDelivery == { kind: "Value", sender: NoSender, target: OriginTell, via: "AskPipe" }
          and deadLetters == preDeadLetters
      else
        lastDelivery == EmptyDelivery and deadLetters == preDeadLetters + 1 and lastDeadLetterSender == NoSender
    )

  val invariant: bool =
    validForwardHop
      and chainHolderAlive
      and stopDeadLettersChainMessage
      and askReplyPipedWithoutSender
      and pipeSuccessDeliversValueAndSender
      and pipeFailureWrapsStatusFailureAndSender
      and forwardPreservesOriginalSender
      and replyReachesOriginalSender

  // --- Positive Runs (PipeToSpec & ForwardActorSpec) ---

  // PipeToSpec.scala:29-33, 41-60: ActorRef pipeTo with default and explicit sender.
  run pipeToActorRefSuccessAndSenderTest =
    init
      .then(startPipe("ActorRef", NoSender))
      .then(completePipeSuccessWith("none"))
      .expect(lastDelivery == { kind: "Value", sender: NoSender, target: Replier, via: "ActorRef" })
      .then(startPipe("ActorRef", OriginTell))
      .then(completePipeSuccessWith("none"))
      .expect(lastDelivery == { kind: "Value", sender: OriginTell, target: Replier, via: "ActorRef" } and invariant)

  // PipeToSpec.scala:35-39: ActorRef pipeTo wraps Failure in Status.Failure.
  run pipeToActorRefFailureTest =
    init
      .then(startPipe("ActorRef", OriginTell))
      .then(completePipeFailureWith("none"))
      .expect(lastDelivery == { kind: "StatusFailure", sender: OriginTell, target: Replier, via: "ActorRef" } and invariant)

  // PipeToSpec.scala:66-102: ActorSelection pipeToSelection success, failure, and sender.
  run pipeToSelectionSuccessFailureAndSenderTest =
    init
      .then(startPipe("ActorSelection", OriginTell))
      .then(completePipeSuccessWith("none"))
      .expect(lastDelivery == { kind: "Value", sender: OriginTell, target: Replier, via: "ActorSelection" })
      .then(startPipe("ActorSelection", OriginTell))
      .then(completePipeFailureWith("none"))
      .expect(lastDelivery == { kind: "StatusFailure", sender: OriginTell, target: Replier, via: "ActorSelection" } and invariant)

  // Stopped destination before async Future completes routes to deadLetters preserving sender.
  run pipeToStoppedTargetDeadLettersTest =
    init
      .then(startPipe("ActorRef", OriginTell))
      .then(stopActor(Replier))
      .then(completePipeSuccessWith("none"))
      .expect(deadLetters == 1 and lastDeadLetterSender == OriginTell and invariant)

  // ForwardActorSpec.scala:45-54: 3-hop forward chain preserves original tell sender.
  run forwardOnTellTest =
    init
      .then(sendTellChain(OriginTell))
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .expect(fwdHop == Replier and fwdSender == OriginTell)
      .then(replierReply)
      .expect(originTellReplies == 1 and lastDelivery.target == OriginTell and invariant)

  // ForwardActorSpec.scala:56-60: 3-hop forward chain preserves ask PromiseActorRef, then pipes result.
  run forwardOnAskWithPipeToTest =
    init
      .then(sendAskChain)
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(replierReply)
      .expect(askCompleted and lastDelivery.target == OriginAsk)
      .then(pipeAskReply)
      .expect(lastDelivery == { kind: "Value", sender: NoSender, target: OriginTell, via: "AskPipe" }
        and originTellReplies == 1 and invariant)

  // A forwarder stopped while the chain message waits in its mailbox sends it
  // to the dead letters with the original sender; the chain ends there.
  run stopChainHolderDeadLettersTest =
    init
      .then(sendTellChain(OriginTell))
      .then(forwardHopWith("none"))
      .expect(fwdHop == Forwarder2)
      .then(stopActor(Forwarder2))
      .expect(fwdHop == 0 and deadLetters == 1 and lastDeadLetterSender == OriginTell
        and originTellReplies == 0 and invariant)

  // Action reachability witness: every action in `step` fires at least once.
  run allActionsReachableTest =
    init
      .then(startPipe("ActorRef", OriginTell))
      .then(completePipeSuccessWith("none"))
      .then(startPipe("ActorSelection", NoSender))
      .then(completePipeFailureWith("none"))
      .then(sendTellChain(OriginTell))
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(replierReply)
      .then(sendAskChain)
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(forwardHopWith("none"))
      .then(replierReply)
      .then(pipeAskReply)
      .then(stopActor(Replier))
      .expect(seenActions == AllActionNames and invariant)

  // --- Negative Controls (proving invariants are non-vacuous) ---

  run bugForwardOverwritesSenderTest =
    init
      .then(sendTellChain(OriginTell))
      .then(forwardHopWith("forward_overwrites_sender"))
      .expect(fwdSender == Forwarder1 and not(forwardPreservesOriginalSender) and not(invariant))

  run bugPipeDropsFailureTest =
    init
      .then(startPipe("ActorRef", OriginTell))
      .then(completePipeFailureWith("pipe_drops_failure"))
      .expect(lastDelivery == EmptyDelivery and not(pipeFailureWrapsStatusFailureAndSender) and not(invariant))

  run bugPipeRawFailureTest =
    init
      .then(startPipe("ActorRef", OriginTell))
      .then(completePipeFailureWith("pipe_raw_failure"))
      .expect(lastDelivery.kind == "RawError" and not(pipeFailureWrapsStatusFailureAndSender) and not(invariant))

  run bugPipeDropsSenderTest =
    init
      .then(startPipe("ActorRef", OriginTell))
      .then(completePipeSuccessWith("pipe_drops_sender"))
      .expect(lastDelivery.sender == NoSender and not(pipeSuccessDeliversValueAndSender) and not(invariant))
}
