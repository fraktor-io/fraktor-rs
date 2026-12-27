// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_handshake {
  // association.phase tracks fraktor_remote_kernel_domain::handshake::HandshakePhase.
  // Handshake.scala:81-219,242-335 and Association.scala:289-328.
  // One association and one outbound lane. The peer and timer supply events.
  // `known` holds every UID that the peer has or had (Association.scala:1178-1205). Each is admitted unless it
  // is retired. Retired UIDs are inputs from the quarantine boundary in the port plan §4.2.
  // The five lane phases carry no payload. Scalar labels keep phase comparisons small in the bounded check.
  type Phase = str
  pure val Start: Phase = "Start"
  pure val Waiting: Phase = "Waiting"
  pure val Completed: Phase = "Completed"
  pure val TimedOut: Phase = "TimedOut"
  pure val Stopped: Phase = "Stopped"

  type Peer = { address: str, uid: int }
  type Request = { from: Peer, to: str }
  type Handshake = RequestFrom(Request) | ResponseFrom(Peer)
  type Deferred = NoCompletion | Completing(Handshake)
  type Output = NothingSent | RequestSent(Request) | UserSent
  type Incoming = NoIncoming | Dropped | Delivered(int)
  type Association = {
    phase: Phase, peerUid: int, known: Set[int], retired: Set[int],
    timeoutArmed: bool, retryArmed: bool, demand: bool, offer: bool,
    pending: bool, injectionDue: bool, idleLongEnough: bool,
    inputAfterProbe: bool, deferredDeadline: bool, heldDuringProbe: bool, originWasKnown: bool,
    requests: int, users: int, output: Output,
    deferred: Deferred, inCallback: bool, requestsAtCallback: int,
    replies: int, reply: Peer, incoming: Incoming,
    idleAtCallback: bool, peerAtCallback: int, renewedAtCallback: bool, respondedSinceIdle: bool, injectTicked: bool,
    admissibleReceipt: bool, completionDropped: bool,
  }

  // The step that a replay plays. A mutant has the name of the step that it breaks.
  type Action =
    | Init | InitKnown | FirstPull | NextPull | RetryTick | OfferUser | SendUser | AcceptProbedInput
    | InjectTick | IdleElapsed | LivenessTick
    | ReceiveHandshake({ message: Handshake, controlLane: bool })
    | CompleteHandshake | ReentrantPull | FinishCallback
    | ReceiveUser({ uid: int })
    | Timeout | PullStoppedLane | CancelLane | RestartLane | RetirePeer

  var association: Association
  var lastAction: Action

  pure val local = { address: "local", uid: 11 }
  pure val remote = { address: "remote", uid: 21 }
  pure val replacement = { address: remote.address, uid: 22 }
  pure val request = { from: local, to: remote.address }
  pure val inboundRequest = { from: remote, to: local.address }
  pure val noPeer = { address: "", uid: 0 }
  // No peer UID registered yet; UIDs on the wire are unsigned, so 0 is a UID like any other.
  pure val unregistered = -1
  pure val zeroPeer = { address: remote.address, uid: 0 }

  pure def livenessInterval(quarantineIdleNanos: int, retryNanos: int): int =
    if (quarantineIdleNanos / 10 > retryNanos) quarantineIdleNanos / 10 else retryNanos

  pure def livenessEnabled(stream: int): bool = stream == 1

  pure def fresh(uid: int, known: Set[int], retired: Set[int]): Association = {
    phase: Start, peerUid: uid, known: known, retired: retired, timeoutArmed: true, retryArmed: false,
    demand: false, offer: false, pending: false, injectionDue: false, idleLongEnough: false,
    inputAfterProbe: false, deferredDeadline: false, heldDuringProbe: false, originWasKnown: false,
    requests: 0, users: 0, output: NothingSent, deferred: NoCompletion, inCallback: false,
    requestsAtCallback: 0, replies: 0, reply: noPeer, incoming: NoIncoming,
    idleAtCallback: false, peerAtCallback: unregistered, renewedAtCallback: false, respondedSinceIdle: false,
    injectTicked: false,
    admissibleReceipt: false, completionDropped: false,
  }

  pure def running(a: Association): bool = a.phase != TimedOut and a.phase != Stopped
  pure def available(a: Association): bool = running(a) and not(a.inCallback)

  pure def completeLane(a: Association, cancelDeadline: bool): Association = {
    ...a, phase: Completed, retryArmed: false, timeoutArmed: a.timeoutArmed and not(cancelDeadline),
  }

  pure def sendRequest(a: Association): Association = {
    ...a, demand: false, requests: a.requests + 1, output: RequestSent(request),
    injectionDue: false, injectTicked: false, idleLongEnough: false,
  }

  action init = all { association' = fresh(unregistered, Set(), Set()), lastAction' = Init }
  action initKnown = all { association' = fresh(remote.uid, Set(remote.uid), Set()), lastAction' = InitKnown }

  pure def firstPulled(a: Association): Association =
    if (a.peerUid != unregistered) completeLane(a, true) else { ...a, phase: Waiting, retryArmed: true }

  action firstPullWith(alwaysSend: bool): bool = {
    val a = association
    val known = a.peerUid != unregistered
    val pulled = firstPulled(a)
    all {
      available(a) and a.phase == Start,
      lastAction' = FirstPull,
      association' = if (alwaysSend or not(known)) sendRequest(pulled) else pulled,
    }
  }

  action firstPull = firstPullWith(true)

  action nextPull = all {
    available(association) and association.phase != Start and not(association.demand),
    lastAction' = NextPull,
    association' = { ...association, demand: true, inputAfterProbe: false, heldDuringProbe: false },
  }

  action retryTick = all {
    available(association) and association.retryArmed and association.demand,
    lastAction' = RetryTick,
    association' = sendRequest(association),
  }

  action offerUser = all {
    available(association) and not(association.offer),
    lastAction' = OfferUser,
    association' = { ...association, offer: true },
  }

  action sendUserWith(waitForCompletion: bool): bool = {
    val a = association
    all {
      available(a) and a.demand and (a.pending or a.offer),
      a.phase == Completed or not(waitForCompletion),
      lastAction' = SendUser,
      association' =
        if (a.pending)
          { ...a, pending: false, demand: false, users: a.users + 1, output: UserSent }
        else if (a.injectionDue) { ...sendRequest(a), pending: true, offer: false }
        else { ...a, offer: false, demand: false, users: a.users + 1, output: UserSent },
    }
  }

  action sendUser = sendUserWith(true)

  // The inlet was pulled before the liveness probe used the outlet. Its message can still arrive.
  action acceptProbedInputWith(holdInput: bool): bool = {
    val a = association
    all {
      available(a) and a.inputAfterProbe and a.offer and not(a.demand or a.pending),
      lastAction' = AcceptProbedInput,
      association' = if (holdInput) {
        ...a, offer: false, pending: true, inputAfterProbe: false, heldDuringProbe: true,
        injectionDue: false, injectTicked: false, idleLongEnough: a.idleLongEnough and not(a.injectionDue),
      } else { ...a, heldDuringProbe: true },
    }
  }

  action acceptProbedInput = acceptProbedInputWith(true)

  // Handshake.scala:206-210: the tick armed by pushHandshakeReq (:167-172) only marks the next
  // message, in any phase and between the completion's events; it sends nothing.
  action injectTickWith(keepEarly: bool): bool = {
    val a = association
    all {
      running(a) and a.requests >= 1 and not(a.injectionDue),
      lastAction' = InjectTick,
      association' = {
        ...a, injectTicked: true,
        injectionDue: keepEarly or (a.phase == Completed and not(a.inCallback)),
      },
    }
  }

  action injectTick = injectTickWith(true)

  action idleElapsed = all {
    available(association) and not(association.idleLongEnough),
    lastAction' = IdleElapsed,
    association' = { ...association, idleLongEnough: true, respondedSinceIdle: false },
  }

  action livenessTick = {
    val a = association
    all {
      available(a) and a.phase == Completed and a.demand and a.idleLongEnough and not(a.pending),
      lastAction' = LivenessTick,
      // Handshake.scala:176-178: only the HandshakeRsp marks the association as used again.
      association' = { ...a, demand: false, inputAfterProbe: true, requests: a.requests + 1, output: RequestSent(request) },
    }
  }

  pure def fromPeer(message: Handshake): Peer =
    match message {
      | RequestFrom(req) => req.from
      | ResponseFrom(peer) => peer
    }

  pure def targetsLocal(message: Handshake): bool =
    match message {
      | RequestFrom(req) => req.to == local.address
      | ResponseFrom(_) => true
    }

  pure def isRequest(message: Handshake): bool =
    match message {
      | RequestFrom(_) => true
      | ResponseFrom(_) => false
    }

  // InboundHandshake is a stage of its own (Handshake.scala:232-287): it admits a handshake
  // whatever the state of the outbound lane. Mutants suppress completion of an admissible receipt.
  action receiveGuarded(
    message: Handshake, controlLane: bool, checkDestination: bool, touchResponse: bool, suppressCompletion: bool
  ): bool = {
    val a = association
    val from = fromPeer(message)
    // Handshake.scala:255-263 touches on receipt of a control-stream response, before any UID check.
    val responded = not(isRequest(message)) and controlLane and from.address == remote.address
    val received = {
      ...a, idleLongEnough: a.idleLongEnough and not(responded and touchResponse),
      respondedSinceIdle: a.respondedSinceIdle or responded,
    }
    val admissible = (isRequest(message) or controlLane) and (not(checkDestination) or targetsLocal(message)) and
      from.address == remote.address
    all {
      a.deferred == NoCompletion,
      lastAction' = ReceiveHandshake({ message: message, controlLane: controlLane }),
      association' =
        if (admissible and not(suppressCompletion))
          { ...received, deferred: Completing(message), admissibleReceipt: true }
        else { ...received, admissibleReceipt: admissible },
    }
  }

  action receiveTouching(
    message: Handshake, controlLane: bool, checkDestination: bool, touchResponse: bool
  ): bool = receiveGuarded(message, controlLane, checkDestination, touchResponse, false)

  action receiveWith(message: Handshake, controlLane: bool, checkDestination: bool): bool =
    receiveTouching(message, controlLane, checkDestination, true)

  action receiveHandshake(message: Handshake, controlLane: bool): bool = receiveWith(message, controlLane, true)

  // Association.scala:295-309 and ArteryTransport.scala:203-221: newIncarnation renews the
  // timestamp only when a different UID replaces a registered one (`newQuarantined` keeps
  // uniqueRemoteAddress).
  pure def replacesPeer(previous: int, uid: int): bool =
    previous != unregistered and uid != previous

  // A running lane's listener runs the completion's callback (Handshake.scala:82-88); a stopped
  // lane removed it (Handshake.scala:106-108). `notifyStopped` is the mutant that still runs it.
  // `rejectRetired` is the mutant that refuses a quarantined UID instead of completing.
  pure def publishCompletion(
    a: Association, message: Handshake, rejectRetired: bool, cancelDeadline: bool, renewAlways: bool,
    notifyStopped: bool
  ): Association = {
    val peer = fromPeer(message)
    val callback = {
      ...a, deferred: NoCompletion, inCallback: running(a) or notifyStopped, requestsAtCallback: a.requests,
      admissibleReceipt: false,
      idleAtCallback: a.idleLongEnough, peerAtCallback: a.peerUid,
    }
    if (rejectRetired and a.retired.contains(peer.uid))
      { ...a, deferred: NoCompletion, admissibleReceipt: false, completionDropped: true }
    else {
      val renews = renewAlways or replacesPeer(a.peerUid, peer.uid)
      val registered = {
        ...callback, peerUid: peer.uid, known: a.known.union(Set(peer.uid)),
        idleLongEnough: a.idleLongEnough and not(renews),
        renewedAtCallback: a.idleLongEnough and renews,
        replies: if (isRequest(message)) a.replies + 1 else a.replies,
        reply: if (isRequest(message)) local else a.reply,
      }
      // Handshake.scala:146-157 registers the lane listener on the first pull.
      if (a.phase == Waiting) completeLane(registered, cancelDeadline) else registered
    }
  }

  action completeNotifying(
    rejectRetired: bool, cancelDeadline: bool, renewAlways: bool, notifyStopped: bool
  ): bool = {
    val a = association
    all {
      a.deferred != NoCompletion,
      lastAction' = CompleteHandshake,
      association' = match a.deferred {
        | Completing(message) =>
          publishCompletion(a, message, rejectRetired, cancelDeadline, renewAlways, notifyStopped)
        | NoCompletion => a
      },
    }
  }

  // The mutant that completes a handshake but leaves it waiting, so a later one waits without a receipt.
  action completeKeepingDeferred = all {
    association.deferred != NoCompletion,
    lastAction' = CompleteHandshake,
    association' = match association.deferred {
      | Completing(message) => { ...publishCompletion(association, message, false, true, false, false), deferred: association.deferred }
      | NoCompletion => association
    },
  }

  action completeRenewing(rejectRetired: bool, cancelDeadline: bool, renewAlways: bool): bool =
    completeNotifying(rejectRetired, cancelDeadline, renewAlways, false)

  action completeWith(rejectRetired: bool, cancelDeadline: bool): bool =
    completeRenewing(rejectRetired, cancelDeadline, false)

  action completeHandshake = completeWith(false, true)

  action reenterWith(deferPull: bool): bool = all {
    association.inCallback,
    lastAction' = ReentrantPull,
    association' = if (deferPull) { ...association, demand: true, inputAfterProbe: false, heldDuringProbe: false } else sendRequest(association),
  }

  action reentrantPull = reenterWith(true)

  action finishCallbackWith(applyDeadline: bool): bool = {
    val a = { ...association, inCallback: false }
    all {
      association.inCallback,
      lastAction' = FinishCallback,
      association' = if (association.deferredDeadline and applyDeadline) shutDown(a, TimedOut)
        else if (a.phase == Start and a.demand) sendRequest(firstPulled(a)) else a,
    }
  }

  action finishCallback = finishCallbackWith(true)

  // Handshake.scala:318-335: a message is delivered when the peer has or had its UID, whatever the state of
  // the lane. `zeroAsUnregistered` is the mutant that reads the unknown UID as 0, as a sentinel would.
  // `requireCurrent` is the mutant that forgets the UIDs that were replaced.
  action receiveUserGuarded(
    uid: int, zeroAsUnregistered: bool, requireRunning: bool, requireCurrent: bool
  ): bool = {
    val a = association
    val known = a.known.contains(uid) and not(a.retired.contains(uid))
    val sentinel = zeroAsUnregistered and a.peerUid == unregistered and uid == 0
    val delivers = and {
      known or sentinel,
      not(requireRunning) or running(a),
      not(requireCurrent) or uid == a.peerUid,
    }
    all {
      a.deferred == NoCompletion,
      lastAction' = ReceiveUser({ uid: uid }),
      association' = { ...a, originWasKnown: known, incoming: if (delivers) Delivered(uid) else Dropped },
    }
  }

  action receiveUserChecking(uid: int, zeroAsUnregistered: bool, requireRunning: bool): bool =
    receiveUserGuarded(uid, zeroAsUnregistered, requireRunning, false)
  action receiveUserWith(uid: int, zeroAsUnregistered: bool): bool = receiveUserChecking(uid, zeroAsUnregistered, false)
  action receiveUser(uid: int): bool = receiveUserWith(uid, false)

  pure def shutDown(a: Association, phase: Phase): Association = {
    ...a, phase: phase, timeoutArmed: false, retryArmed: false,
    demand: false, offer: false, pending: false, inCallback: false, deferredDeadline: false, inputAfterProbe: false,
    heldDuringProbe: false,
  }

  action timeoutWith(cleanup: bool): bool = all {
    running(association) and association.timeoutArmed,
    lastAction' = Timeout,
    association' = if (association.inCallback)
      { ...association, deferredDeadline: association.deferredDeadline or not(association.demand) }
      else if (cleanup) shutDown(association, TimedOut) else { ...association, phase: TimedOut },
  }

  action timeout = timeoutWith(true)

  action pullStoppedLane = all { not(running(association)), lastAction' = PullStoppedLane, association' = association }

  action cancelLane = all {
    running(association),
    lastAction' = CancelLane,
    association' = shutDown(association, Stopped),
  }

  action restartLane = all {
    not(running(association)),
    lastAction' = RestartLane,
    association' = {
      ...fresh(association.peerUid, association.known, association.retired),
      deferred: association.deferred, admissibleReceipt: association.admissibleReceipt,
    },
  }

  // ArteryTransport.scala:211-221: newQuarantined records the UID in quarantined while keeping
  // uniqueRemoteAddress.
  action retirePeer = all {
    available(association) and association.peerUid != unregistered,
    lastAction' = RetirePeer,
    association' = {
      ...fresh(association.peerUid, association.known, association.retired.union(Set(association.peerUid))),
      deferred: association.deferred, admissibleReceipt: association.admissibleReceipt,
    },
  }

  action step = {
    nondet message = Set(
      RequestFrom(inboundRequest), RequestFrom({ ...inboundRequest, to: "wrong" }),
      RequestFrom({ from: local, to: local.address }),
      ResponseFrom(remote), ResponseFrom(replacement), ResponseFrom({ ...remote, address: "other" }),
      ResponseFrom(zeroPeer), ResponseFrom({ ...remote, uid: local.uid })
    ).oneOf()
    nondet controlLane = Bool.oneOf()
    nondet uid = Set(remote.uid, replacement.uid, 0, 99).oneOf()
    any {
      firstPull, nextPull, retryTick, offerUser, sendUser, acceptProbedInput, injectTick, idleElapsed, livenessTick,
      receiveHandshake(message, controlLane), completeHandshake, finishCallback, reentrantPull,
      receiveUser(uid), timeout, pullStoppedLane, cancelLane, restartLane, retirePeer,
    }
  }

  val beginsWithRequest =
    Set(Waiting, Completed).contains(association.phase) implies association.requests >= 1

  val userAfterCompletion =
    association.users > 0 implies association.peerUid != unregistered and association.requests > 0

  val canonicalDestination =
    match association.deferred {
      | Completing(message) => targetsLocal(message) and fromPeer(message).address == remote.address
      | NoCompletion => true
    }

  val retiredUidNeverDelivered =
    match association.incoming {
      | Delivered(uid) => not(association.retired.contains(uid))
      | _ => true
    }

  val retiredHandshakeCompletes = not(association.completionDropped)

  // The lane side of a stopped lane: no timers, nothing waiting, and no completion callback.
  // Handshakes still waiting for completion belong to the inbound side (receiptDeferred).
  val terminalLaneClean =
    not(running(association)) implies
      not(association.timeoutArmed or association.retryArmed or association.pending or association.offer) and
        not(association.inCallback)

  // The inbound side admits a handshake whatever the state of the lane, and only an admitted
  // handshake waits for completion.
  val receiptDeferred = association.admissibleReceipt == (association.deferred != NoCompletion)

  // A user message is delivered only once a peer UID is registered (UID 0 included).
  val deliveredFromPeer =
    match association.incoming {
      | Delivered(_) => association.peerUid != unregistered
      | _ => true
    }

  val timersMatchLanePhase =
    Set(Start, Waiting, Completed, TimedOut, Stopped).contains(association.phase) and
    association.timeoutArmed == Set(Start, Waiting).contains(association.phase) and
      association.retryArmed == (association.phase == Waiting)

  val callbackDoesNotSend =
    association.inCallback implies association.requests == association.requestsAtCallback

  // The completion that entered the callback renewed the timestamp exactly when it replaced a UID.
  val renewsOnlyOnReplacement =
    association.inCallback implies association.renewedAtCallback == (
      association.idleAtCallback and replacesPeer(association.peerAtCallback, association.peerUid)
    )

  val responseRenews = association.respondedSinceIdle implies not(association.idleLongEnough)

  val tickMarksInjection = association.injectTicked implies association.injectionDue

  val probedInputWaitsForPull = association.heldDuringProbe implies association.pending
  val deadlineSettlesAtReturn = association.deferredDeadline implies association.inCallback
  val admissionFollowsOrigin = match association.incoming {
    | Delivered(_) => association.originWasKnown
    | Dropped => not(association.originWasKnown)
    | NoIncoming => true
  }

  // The current UID and the quarantined ones are UIDs of the peer.
  val peerIsKnown =
    (association.peerUid != unregistered implies association.known.contains(association.peerUid)) and
      association.retired.subseteq(association.known)

  val invariant = and {
    peerIsKnown,
    beginsWithRequest, userAfterCompletion, canonicalDestination,
    retiredUidNeverDelivered, retiredHandshakeCompletes, terminalLaneClean, callbackDoesNotSend, timersMatchLanePhase,
    renewsOnlyOnReplacement, responseRenews, tickMarksInjection, receiptDeferred, deliveredFromPeer,
    probedInputWaitsForPull, deadlineSettlesAtReturn, admissionFollowsOrigin,
  }

  action mutantFirstPullStep = any { step, firstPullWith(false) }
  action mutantEarlyMessageStep = any { step, sendUserWith(false) }
  action mutantDestinationStep = any {
    step, receiveWith(RequestFrom({ ...inboundRequest, to: "wrong" }), true, false),
  }
  action mutantRejectRetiredStep = any { step, completeWith(true, true) }
  action mutantTimeoutStep = any { step, timeoutWith(false) }
  action mutantCallbackStep = any { step, reenterWith(false) }
  action mutantCompletedDeadlineStep = any { step, completeWith(false, false) }
  action mutantRenewEveryRegistrationStep = any { step, completeRenewing(false, true, true) }
  action mutantDropEarlyInjectStep = any { step, injectTickWith(false) }
  action mutantKeepDeferredStep = any { step, completeKeepingDeferred }
  action mutantZeroAsUnregisteredStep = any { step, receiveUserWith(0, true) }
  action mutantIgnoreWhileStoppedStep = any {
    step, receiveGuarded(RequestFrom(inboundRequest), false, true, true, not(running(association))),
  }

  action rejectLocalUid(message: Handshake, controlLane: bool): bool =
    receiveGuarded(message, controlLane, true, true, fromPeer(message).uid == local.uid)

  action mutantRejectLocalUidStep = any {
    step, rejectLocalUid(ResponseFrom({ ...remote, uid: local.uid }), true),
  }
  action mutantNotifyStoppedLaneStep = any { step, completeNotifying(false, true, false, true) }
  action mutantSkipResponseTouchStep = any { step, receiveTouching(ResponseFrom(remote), true, true, false) }
  action mutantProbedInputStep = any { step, acceptProbedInputWith(false) }
  action mutantCallbackDeadlineStep = any { step, finishCallbackWith(false) }
  action mutantForgetEarlierUidStep = any { step, receiveUserGuarded(remote.uid, false, false, true) }
  action mutantStoppedUserStep = any { step, receiveUserChecking(remote.uid, false, true) }

  run firstPullSendsRequestTest =
    init.then(firstPull).expect(association.output == RequestSent(request) and association.retryArmed)
      .then(initKnown).then(firstPull).expect(and {
        association.phase == Completed, association.output == RequestSent(request),
        not(association.timeoutArmed or association.retryArmed),
      })

  run waitAndRetryTest =
    init.then(firstPull).then(offerUser).then(nextPull)
      .then(retryTick).expect(association.requests == 2 and association.users == 0)
      .then(receiveHandshake(ResponseFrom(remote), true))
      .expect(association.phase == Waiting and association.offer and association.peerUid == unregistered)
      .then(completeHandshake).expect(association.phase == Completed and timersMatchLanePhase)
      .then(reentrantPull).expect(association.demand and callbackDoesNotSend)
      .then(finishCallback).then(sendUser)
      .expect(association.output == UserSent and association.users == 1 and not(association.retryArmed))

  run firstPullDuringCallbackTest =
    init.then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .then(reentrantPull).expect(association.demand and association.requests == 0 and callbackDoesNotSend)
      .then(finishCallback)
      .expect(association.phase == Completed and association.requests == 1 and not(association.demand))

  run requestCompletesAndRespondsTest =
    init.then(receiveUser(99)).expect(association.incoming == Dropped)
      .then(receiveHandshake(RequestFrom({ ...inboundRequest, to: "wrong" }), true))
      .expect(association.deferred == NoCompletion and association.replies == 0)
      .then(receiveHandshake(RequestFrom({ from: local, to: local.address }), true))
      .expect(association.deferred == NoCompletion)
      .then(receiveHandshake(RequestFrom(inboundRequest), false)).then(completeHandshake)
      .expect(association.reply == local and association.replies == 1 and association.peerUid == remote.uid)
      .then(finishCallback).then(receiveUser(remote.uid)).expect(association.incoming == Delivered(remote.uid))

  run quarantinedRequestRepliesTest =
    initKnown.then(retirePeer).then(idleElapsed)
      .then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(and {
        association.peerUid == remote.uid, association.replies == 1, association.reply == local,
        association.idleLongEnough, association.inCallback, association.retired.contains(remote.uid),
      })

  run quarantinedHandshakeCompletesTest =
    initKnown.then(retirePeer).then(idleElapsed)
      .then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(and {
        association.peerUid == remote.uid, association.replies == 1, association.reply == local,
        association.idleLongEnough, association.inCallback, association.retired.contains(remote.uid),
      })
      .then(finishCallback).then(receiveUser(remote.uid)).expect(association.incoming == Dropped)
      .then(firstPull).expect(association.phase == Completed)
      .then(receiveHandshake(ResponseFrom(replacement), true)).then(completeHandshake).then(finishCallback)
      .expect(association.peerUid == replacement.uid and association.retired.contains(remote.uid))
      .then(idleElapsed).then(receiveHandshake(ResponseFrom(remote), true))
      .expect(not(association.idleLongEnough) and association.peerUid == replacement.uid)
      .then(completeHandshake)
      .expect(association.peerUid == remote.uid and association.inCallback and association.retired.contains(remote.uid))
      .then(finishCallback).then(receiveUser(remote.uid)).expect(association.incoming == Dropped)

  // Association.scala:1178-1205: a new UID of the peer is added to the ones that it had.
  run earlierUidIsDeliveredTest =
    initKnown.then(receiveHandshake(RequestFrom({ ...inboundRequest, from: replacement }), true))
      .then(completeHandshake).then(finishCallback)
      .expect(association.peerUid == replacement.uid and association.known == Set(remote.uid, replacement.uid))
      .then(receiveUser(remote.uid)).expect(association.incoming == Delivered(remote.uid) and invariant)
      .then(retirePeer).then(receiveUser(replacement.uid)).expect(association.incoming == Dropped and invariant)
      .then(receiveUser(remote.uid)).expect(association.incoming == Delivered(remote.uid) and invariant)
      .then(receiveUser(99)).expect(association.incoming == Dropped and invariant)

  run earlierQuarantinedUidIsDroppedTest =
    initKnown.then(retirePeer).then(receiveHandshake(ResponseFrom(replacement), true))
      .then(completeHandshake).then(finishCallback)
      .then(receiveUser(remote.uid)).expect(association.incoming == Dropped and invariant)
      .then(receiveUser(replacement.uid)).expect(association.incoming == Delivered(replacement.uid) and invariant)

  run bugForgetEarlierUidTest =
    initKnown.then(receiveHandshake(ResponseFrom(replacement), true)).then(completeHandshake)
      .then(receiveUserGuarded(remote.uid, false, false, true)).expect(not(admissionFollowsOrigin))

  run requestTimestampsTest =
    init.then(idleElapsed)
      .then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(association.idleLongEnough and association.peerUid == remote.uid)
      .then(finishCallback)
      .then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(association.idleLongEnough and association.replies == 2)
      .then(finishCallback)
      .then(receiveHandshake(RequestFrom({ ...inboundRequest, from: replacement }), true))
      .expect(association.idleLongEnough and association.peerUid == remote.uid)
      .then(completeHandshake)
      .expect(not(association.idleLongEnough) and association.peerUid == replacement.uid)
      .then(finishCallback)

  run requestAfterQuarantineRenewsTest =
    initKnown.then(retirePeer).then(idleElapsed)
      .then(receiveHandshake(RequestFrom({ ...inboundRequest, from: replacement }), true))
      .expect(association.idleLongEnough and association.peerUid == remote.uid)
      .then(completeHandshake)
      .expect(not(association.idleLongEnough) and association.peerUid == replacement.uid)
      .then(finishCallback)

  run responseFromLocalUidTouchesTest =
    init.then(firstPull).then(idleElapsed)
      .then(receiveHandshake(ResponseFrom({ ...remote, uid: local.uid }), true))
      .expect(not(association.idleLongEnough) and association.deferred != NoCompletion)
      .then(completeHandshake).then(finishCallback)
      .expect(association.peerUid == local.uid and association.phase == Completed)

  run livenessSettingsTest = and {
    livenessEnabled(1), not(livenessEnabled(2)), not(livenessEnabled(3)),
    livenessInterval(21600000000000, 1000000000) == 2160000000000,
    livenessInterval(21600000000000, 3000000000000) == 3000000000000,
    livenessInterval(19, 0) == 1,
  }

  run injectBeforeCompletionTest =
    init.then(firstPull).then(injectTick).expect(association.injectionDue and association.phase == Waiting)
      .then(offerUser).then(nextPull)
      .then(receiveHandshake(ResponseFrom(remote), true)).then(completeHandshake).then(finishCallback)
      .then(sendUser)
      .expect(association.output == RequestSent(request) and association.pending and association.users == 0)
      .then(nextPull).then(sendUser).expect(association.output == UserSent and association.users == 1)

  run injectThenLivenessProbeTest =
    initKnown.then(firstPull).then(injectTick).then(idleElapsed).then(nextPull).then(livenessTick)
      .expect(association.requests == 2 and association.injectionDue and association.injectTicked)

  run inputAfterLivenessProbeTest =
    initKnown.then(firstPull).then(injectTick).then(idleElapsed).then(nextPull).then(livenessTick)
      .then(offerUser).then(acceptProbedInput)
      .expect(association.pending and not(association.injectionDue or association.idleLongEnough) and association.requests == 2)
      .then(nextPull).then(sendUser).expect(association.output == UserSent and association.requests == 2)
      .then(initKnown).then(firstPull).then(idleElapsed).then(nextPull).then(livenessTick)
      .then(offerUser).then(acceptProbedInput).expect(association.pending and association.idleLongEnough)
      .then(nextPull).then(sendUser).expect(association.output == UserSent and association.requests == 2)

  run bugWaitForAnotherPullAfterProbeTest =
    initKnown.then(firstPull).then(injectTick).then(idleElapsed).then(nextPull).then(livenessTick)
      .then(offerUser).then(acceptProbedInputWith(false)).then(nextPull).then(sendUser)
      .expect(association.output == RequestSent(request) and association.users == 0 and association.requests == 3)

  run callbackDeadlineTest =
    init.then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake).then(timeout)
      .expect(association.inCallback and association.phase == Start).then(finishCallback)
      .then(pullStoppedLane).expect(association.phase == TimedOut and association.requests == 0)
      .then(init).then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .then(timeout).then(reentrantPull).then(finishCallback)
      .expect(association.phase == TimedOut and association.requests == 0)
      .then(init).then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .then(reentrantPull).then(timeout).then(finishCallback)
      .expect(association.phase == Completed and association.requests == 1)

  run bugDiscardCallbackDeadlineTest =
    init.then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .then(timeout).then(finishCallbackWith(false)).then(firstPull)
      .expect(association.phase == Completed and association.requests == 1)

  run stoppedLaneUserDeliveryTest =
    init.then(timeout).then(receiveUser(remote.uid)).expect(association.incoming == Dropped)
      .then(receiveHandshake(RequestFrom(inboundRequest), false)).then(completeHandshake)
      .then(receiveUser(remote.uid)).expect(association.incoming == Delivered(remote.uid) and association.phase == TimedOut)
      .then(initKnown).then(cancelLane).then(receiveUser(remote.uid))
      .expect(association.incoming == Delivered(remote.uid) and association.phase == Stopped)
      .then(receiveUser(99)).expect(association.incoming == Dropped)

  run bugDropKnownWhileStoppedTest =
    init.then(timeout).then(receiveHandshake(RequestFrom(inboundRequest), false)).then(completeHandshake)
      .then(receiveUserChecking(remote.uid, false, true)).expect(association.incoming == Dropped)

  run injectDuringCallbackTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true)).then(completeHandshake)
      .then(injectTick).expect(association.inCallback and association.injectionDue)
      .then(finishCallback).then(nextPull).then(offerUser).then(sendUser)
      .expect(association.output == RequestSent(request) and association.pending and association.users == 0)

  run stoppedLaneStillRegistersTest =
    init.then(firstPull).then(timeout).expect(association.phase == TimedOut)
      .then(receiveHandshake(RequestFrom(inboundRequest), false))
      .expect(association.deferred == Completing(RequestFrom(inboundRequest)))
      .then(completeHandshake)
      .expect(and {
        association.peerUid == remote.uid, association.replies == 1, association.reply == local,
        association.phase == TimedOut, not(association.inCallback), terminalLaneClean,
      })
      .then(restartLane).then(firstPull).expect(association.phase == Completed)

  run stoppedLaneAdmitsRequestTest =
    init.then(firstPull).then(timeout).then(receiveHandshake(RequestFrom(inboundRequest), false))
      .expect(association.deferred == Completing(RequestFrom(inboundRequest)))

  run stoppedLaneCompletionTest =
    init.then(firstPull).then(timeout).then(receiveHandshake(RequestFrom(inboundRequest), false))
      .then(completeHandshake)
      .expect(association.peerUid == remote.uid and association.replies == 1 and not(association.inCallback))

  run zeroUidPeerTest =
    init.then(receiveUser(0)).expect(association.incoming == Dropped and association.peerUid == unregistered)
      .then(firstPull).then(receiveHandshake(ResponseFrom(zeroPeer), true)).then(completeHandshake).then(finishCallback)
      .expect(association.peerUid == 0)
      .then(receiveUser(0)).expect(association.incoming == Delivered(0))
      .then(idleElapsed).then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(association.peerUid == remote.uid and not(association.idleLongEnough))
      .then(finishCallback)

  run timeoutAndCancellationTest =
    init.then(firstPull).then(offerUser).then(receiveHandshake(ResponseFrom(remote), true))
      .then(timeout).expect(association.phase == TimedOut and terminalLaneClean)
      .then(restartLane).then(firstPull).expect(association.requests == 1 and association.users == 0)
      .then(initKnown).then(firstPull).then(injectTick).then(nextPull).then(offerUser).then(sendUser)
      .expect(association.pending).then(cancelLane).expect(association.phase == Stopped and terminalLaneClean)

  action peerKnownBeforePull =
    init.then(receiveHandshake(RequestFrom(inboundRequest), false)).then(completeHandshake).then(finishCallback)

  run deadlineBeforeFirstPullTest =
    peerKnownBeforePull.expect(association.phase == Start and association.peerUid == remote.uid and association.timeoutArmed)
      .then(timeout).expect(association.phase == TimedOut and terminalLaneClean)
      .then(peerKnownBeforePull).then(firstPull).expect(and {
        association.phase == Completed, association.output == RequestSent(request),
        not(association.timeoutArmed or association.retryArmed),
      })

  run injectThenDrainPendingTest =
    initKnown.then(firstPull).then(injectTick).then(offerUser).then(nextPull).then(sendUser)
      .expect(association.output == RequestSent(request) and association.pending and association.users == 0)
      .then(nextPull).then(sendUser)
      .expect(association.output == UserSent and association.users == 1 and not(association.pending))

  run idleLivenessProbeTest =
    initKnown.then(firstPull).then(idleElapsed).then(nextPull).then(livenessTick)
      .expect(association.output == RequestSent(request) and association.requests == 2 and association.users == 0)

  run bugSkipFirstRequestForKnownPeerTest =
    initKnown.then(firstPullWith(false)).expect(not(beginsWithRequest))

  run bugSendUserBeforeResponseTest =
    init.then(firstPull).then(nextPull).then(offerUser).then(sendUserWith(false)).expect(not(userAfterCompletion))

  run bugAcceptWrongDestinationTest =
    init.then(receiveWith(RequestFrom({ ...inboundRequest, to: "wrong" }), true, false))
      .expect(not(canonicalDestination))

  run bugRejectRetiredUidTest =
    initKnown.then(retirePeer).then(receiveHandshake(RequestFrom(inboundRequest), true))
      .then(completeWith(true, true)).expect(not(retiredHandshakeCompletes))

  run bugKeepLaneStateAtTimeoutTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true))
      .then(timeoutWith(false)).expect(not(terminalLaneClean))

  run bugSendRequestFromCompletionCallbackTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true)).then(completeHandshake)
      .then(reenterWith(false)).expect(not(callbackDoesNotSend))

  run bugKeepDeadlineAfterLaneCompletesTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true)).then(completeWith(false, false))
      .expect(association.phase == Completed and not(timersMatchLanePhase))
      .then(finishCallback).then(timeout).expect(association.phase == TimedOut)

  run bugRenewEveryRegistrationTest =
    init.then(idleElapsed).then(receiveHandshake(RequestFrom(inboundRequest), true))
      .then(completeRenewing(false, true, true)).expect(not(renewsOnlyOnReplacement))

  run bugSkipResponseTouchTest =
    init.then(firstPull).then(idleElapsed).then(receiveTouching(ResponseFrom(remote), true, true, false))
      .expect(not(responseRenews))

  run bugDropEarlyInjectTest =
    init.then(firstPull).then(injectTickWith(false)).expect(not(tickMarksInjection))

  run bugIgnoreWhileStoppedTest =
    init.then(firstPull).then(timeout)
      .then(receiveGuarded(RequestFrom(inboundRequest), false, true, true, not(running(association))))
      .expect(not(receiptDeferred))

  run bugRejectLocalUidTest =
    init.then(rejectLocalUid(ResponseFrom({ ...remote, uid: local.uid }), true)).expect(not(receiptDeferred))

  run bugNotifyStoppedLaneTest =
    init.then(firstPull).then(timeout).then(receiveHandshake(RequestFrom(inboundRequest), false))
      .then(completeNotifying(false, true, false, true)).expect(not(terminalLaneClean))

  run bugDeliverToUnregisteredZeroTest =
    init.then(receiveUserWith(0, true)).expect(not(deliveredFromPeer))

  run bugKeepDeferredAfterCompletionTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true)).then(completeKeepingDeferred)
      .expect(not(receiptDeferred))
}
