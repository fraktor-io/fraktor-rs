// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Where a message from another system goes, and what the log tells of it, for each setting of
// `untrusted-mode` and `log-received-messages` and with debug logging on or off.
//
// The actors are those of UntrustedSpec: `/user/receptionist` is the one trusted selection path. It has a
// child `child1`, and a child `user` that has a child `receptionist` of its own. A selection of
// `/user/receptionist` that starts from the receptionist and not from the root reaches that inner actor.
//
// Each step makes a dispatcher with settings of its own and gives it one message. A dispatcher keeps
// nothing from one message to the next, and reads at its creation whether debug logging is on.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:33-126
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:105-183, remote/src/test/scala/org/apache/pekko/remote/MessageLoggingSpec.scala:77-85
// Differences: none.
//
// Left out: a message for the root guardian that is no selection. What the root guardian does with it is
// not part of this contract.
module untrusted_message_dispatch_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:37-50
  type Config = { untrusted: bool, logReceive: bool, debugEnabled: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:62-116
  type Recipient = RemoteDaemon | RootGuardian | ReceptionistRef | RemoteActor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:166
  type SelectedPath = ReceptionistPath | ChildPath

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:291-297
  type SelectionMessage = { path: SelectedPath, harmful: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:80-103
  type Message = Ordinary | Harmful | SystemMessage | Selection(SelectionMessage)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:43-69
  type LocalActor = Receptionist | Child | InnerReceptionist

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:74-114
  type Delivery = NotDelivered | ToDaemon | Told(LocalActor) | SystemMessageSent(LocalActor) | NobodySelected | ToRemoteActor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:66-121
  type LogEntry =
    | DaemonMessageReceived
    | MessageReceived
    | RemoteMessageReceived
    | DaemonMessageDropped
    | SelectionDropped
    | HarmfulMessageDropped
    | UnknownRecipient

  // fraktor-added: what one message leads to.
  type Response = { delivery: Delivery, log: List[LogEntry] }

  // fraktor-added: the message of the last step, and the settings and the recipient that it had.
  type Last = NothingDispatched | Dispatched({ config: Config, recipient: Recipient, message: Message })

  // fraktor-added: one record for the last message and its response.
  type State = { last: Last, delivery: Delivery, log: List[LogEntry] }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no message has arrived.
  pure val initial: State = { last: NothingDispatched, delivery: NotDelivered, log: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:73
  pure def isTrusted(path: SelectedPath): bool = path == ReceptionistPath

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:82-84
  pure def dropsSelection(config: Config, recipient: Recipient, selection: SelectionMessage): bool =
    config.untrusted and or {
      not(isTrusted(selection.path)),
      selection.harmful,
      recipient != RootGuardian,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:208-271
  pure def selected(recipient: Recipient, path: SelectedPath): Delivery =
    if (recipient == RootGuardian) match path {
      | ReceptionistPath => Told(Receptionist)
      | ChildPath => Told(Child)
    }
    else match path {
      | ReceptionistPath => Told(InnerReceptionist)
      | ChildPath => NobodySelected
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:69-107
  pure def received(config: Config, entry: LogEntry): List[LogEntry] =
    if (config.logReceive and config.debugEnabled) [entry] else []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:66-95
  pure def dropped(config: Config, entry: LogEntry): List[LogEntry] =
    if (config.debugEnabled) [entry] else []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:80-104
  pure def handledLocally(config: Config, recipient: Recipient, message: Message): Response = {
    pure val harmful = { delivery: NotDelivered, log: dropped(config, HarmfulMessageDropped) }
    match message {
      | Selection(selection) =>
          if (dropsSelection(config, recipient, selection))
            { delivery: NotDelivered, log: dropped(config, SelectionDropped) }
          else { delivery: selected(recipient, selection.path), log: [] }
      | Harmful => if (config.untrusted) harmful else { delivery: Told(Receptionist), log: [] }
      | SystemMessage => if (config.untrusted) harmful else { delivery: SystemMessageSent(Receptionist), log: [] }
      | Ordinary => { delivery: Told(Receptionist), log: [] }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:77-104
  pure def dispatchedLocally(config: Config, recipient: Recipient, message: Message): Response = {
    pure val response = handledLocally(config, recipient, message)
    { ...response, log: received(config, MessageReceived).concat(response.log) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:62-123
  pure def respond(config: Config, recipient: Recipient, message: Message): Response = match recipient {
    | RemoteDaemon =>
        if (config.untrusted) { delivery: NotDelivered, log: dropped(config, DaemonMessageDropped) }
        else { delivery: ToDaemon, log: received(config, DaemonMessageReceived) }
    | RootGuardian => dispatchedLocally(config, recipient, message)
    | ReceptionistRef => dispatchedLocally(config, recipient, message)
    | RemoteActor =>
        if (config.untrusted) { delivery: NotDelivered, log: [UnknownRecipient] }
        else { delivery: ToRemoteActor, log: received(config, RemoteMessageReceived) }
  }

  // fraktor-added: the state after a message had `response`.
  pure def after(config: Config, recipient: Recipient, message: Message, response: Response): State = {
    last: Dispatched({ config: config, recipient: recipient, message: message }),
    delivery: response.delivery,
    log: response.log,
  }

  // fraktor-added: the settings of UntrustedSpec, which does not log received messages.
  pure def untrustedConfig(debugEnabled: bool): Config =
    { untrusted: true, logReceive: false, debugEnabled: debugEnabled }

  // fraktor-added: a message that no dispatcher has got yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:48-124
  action dispatchOne(config: Config, recipient: Recipient, message: Message): bool =
    state' = after(config, recipient, message, respond(config, recipient, message))

  // fraktor-added: any message for any recipient with any settings, apart from what the header leaves out.
  action dispatch: bool = {
    nondet untrusted = Set(false, true).oneOf()
    nondet logReceive = Set(false, true).oneOf()
    nondet debugEnabled = Set(false, true).oneOf()
    nondet recipient = Set(RemoteDaemon, RootGuardian, ReceptionistRef, RemoteActor).oneOf()
    nondet message = Set(
      Ordinary,
      Harmful,
      SystemMessage,
      Selection({ path: ReceptionistPath, harmful: false }),
      Selection({ path: ReceptionistPath, harmful: true }),
      Selection({ path: ChildPath, harmful: false }),
      Selection({ path: ChildPath, harmful: true })
    ).oneOf()
    all {
      not(recipient == RootGuardian and Set(Ordinary, Harmful, SystemMessage).contains(message)),
      dispatchOne({ untrusted: untrusted, logReceive: logReceive, debugEnabled: debugEnabled }, recipient, message),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { dispatch }

  // fraktor-added: negative control, a selection may start from an actor other than the root guardian.
  action mutantAllowNonRootAnchorSelection: bool = state' = after(
    untrustedConfig(true),
    ReceptionistRef,
    Selection({ path: ReceptionistPath, harmful: false }),
    { delivery: Told(InnerReceptionist), log: [] }
  )

  // fraktor-added: negative control, a path below a trusted path is trusted as well.
  action mutantAllowChildOfTrustedPath: bool = state' = after(
    untrustedConfig(true),
    RootGuardian,
    Selection({ path: ChildPath, harmful: false }),
    { delivery: Told(Child), log: [] }
  )

  // fraktor-added: negative control, the message inside a selection is not looked at.
  action mutantAllowHarmfulInSelection: bool = state' = after(
    untrustedConfig(true),
    RootGuardian,
    Selection({ path: ReceptionistPath, harmful: true }),
    { delivery: Told(Receptionist), log: [] }
  )

  // fraktor-added: negative control, `log-received-messages` alone turns the entries on.
  action mutantLogReceiveIgnoringDebugFlag: bool = state' = after(
    { untrusted: false, logReceive: true, debugEnabled: false },
    ReceptionistRef,
    Ordinary,
    { delivery: Told(Receptionist), log: [MessageReceived] }
  )

  // fraktor-added: negative control, an untrusted system passes messages on to a third one.
  action mutantForwardRemoteWhenUntrusted: bool = state' = after(
    untrustedConfig(true), RemoteActor, Ordinary, { delivery: ToRemoteActor, log: [] }
  )

  // fraktor-added: next-state relation with the first negative control.
  action mutantAllowNonRootAnchorSelectionStep: bool = any { dispatch, mutantAllowNonRootAnchorSelection }

  // fraktor-added: next-state relation with the second negative control.
  action mutantAllowChildOfTrustedPathStep: bool = any { dispatch, mutantAllowChildOfTrustedPath }

  // fraktor-added: next-state relation with the third negative control.
  action mutantAllowHarmfulInSelectionStep: bool = any { dispatch, mutantAllowHarmfulInSelection }

  // fraktor-added: next-state relation with the fourth negative control.
  action mutantLogReceiveIgnoringDebugFlagStep: bool = any { dispatch, mutantLogReceiveIgnoringDebugFlag }

  // fraktor-added: next-state relation with the fifth negative control.
  action mutantForwardRemoteWhenUntrustedStep: bool = any { dispatch, mutantForwardRemoteWhenUntrusted }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:113-126
  val noDaemonDeliveryWhenUntrusted: bool = match state.last {
    | Dispatched(d) => d.config.untrusted implies state.delivery != ToDaemon
    | NothingDispatched => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:128-147
  val noHarmfulOrSystemMessageWhenUntrusted: bool = match state.last {
    | Dispatched(d) =>
        (d.config.untrusted and Set(Harmful, SystemMessage).contains(d.message)) implies state.delivery == NotDelivered
    | NothingDispatched => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:149-181
  val onlyTrustedSelectionsWhenUntrusted: bool = match state.last {
    | Dispatched(d) => match d.message {
        | Selection(selection) => d.config.untrusted implies {
            (state.delivery != NotDelivered) iff and {
              d.recipient == RootGuardian,
              selection == { path: ReceptionistPath, harmful: false },
            }
          }
        | Ordinary => true
        | Harmful => true
        | SystemMessage => true
      }
    | NothingDispatched => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:106-121
  val remoteActorIsUnknownWhenUntrusted: bool = match state.last {
    | Dispatched(d) =>
        (state.log == [UnknownRecipient] and state.delivery == NotDelivered)
          iff (d.config.untrusted and d.recipient == RemoteActor)
    | NothingDispatched => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/MessageLoggingSpec.scala:78-85
  val noReceivedEntryWithoutDebugLogging: bool = match state.last {
    | Dispatched(d) => (state.log.indices().exists(i =>
        Set(DaemonMessageReceived, MessageReceived, RemoteMessageReceived).contains(state.log[i])))
          implies (d.config.debugEnabled and d.config.logReceive)
    | NothingDispatched => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:62-123
  val trustedMessagesAreDelivered: bool = match state.last {
    | Dispatched(d) => not(d.config.untrusted) implies state.delivery != NotDelivered
    | NothingDispatched => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:62-123
  val invariant: bool = and {
    noDaemonDeliveryWhenUntrusted,
    noHarmfulOrSystemMessageWhenUntrusted,
    onlyTrustedSelectionsWhenUntrusted,
    remoteActorIsUnknownWhenUntrusted,
    noReceivedEntryWithoutDebugLogging,
    trustedMessagesAreDelivered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:107-111
  run allowSelectionOfTrustedPathTest = init
    .then(dispatchOne(untrustedConfig(true), RootGuardian, Selection({ path: ReceptionistPath, harmful: false })))
    .expect(state.delivery == Told(Receptionist) and state.log == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:113-126
  run discardMessagesToRemoteDaemonTest = init
    .then(dispatchOne(untrustedConfig(true), RemoteDaemon, Ordinary))
    .expect(state.delivery == NotDelivered and state.log == [DaemonMessageDropped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:128-147
  run discardHarmfulAndSystemMessagesTest = init
    .then(dispatchOne(untrustedConfig(true), ReceptionistRef, Harmful))
    .expect(state.delivery == NotDelivered and state.log == [HarmfulMessageDropped] and invariant)
    .then(dispatchOne(untrustedConfig(false), ReceptionistRef, SystemMessage))
    .expect(state.delivery == NotDelivered and state.log == [] and invariant)
    .then(dispatchOne(untrustedConfig(true), ReceptionistRef, Ordinary))
    .expect(state.delivery == Told(Receptionist) and state.log == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala:155-181
  run discardOtherSelectionsTest = init
    .then(dispatchOne(untrustedConfig(true), ReceptionistRef, Selection({ path: ReceptionistPath, harmful: false })))
    .expect(state.delivery == NotDelivered and state.log == [SelectionDropped] and invariant)
    .then(dispatchOne(untrustedConfig(true), RootGuardian, Selection({ path: ChildPath, harmful: false })))
    .expect(state.delivery == NotDelivered and state.log == [SelectionDropped] and invariant)
    .then(dispatchOne(untrustedConfig(true), RootGuardian, Selection({ path: ReceptionistPath, harmful: true })))
    .expect(state.delivery == NotDelivered and state.log == [SelectionDropped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:78-104
  run receivedEntryComesBeforeTheDropTest = init
    .then(dispatchOne({ untrusted: true, logReceive: true, debugEnabled: true }, ReceptionistRef, Harmful))
    .expect(state.log == [MessageReceived, HarmfulMessageDropped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:106-121
  run remoteRecipientTest = init
    .then(dispatchOne({ untrusted: false, logReceive: true, debugEnabled: true }, RemoteActor, Ordinary))
    .expect(state.delivery == ToRemoteActor and state.log == [RemoteMessageReceived] and invariant)
    .then(dispatchOne(untrustedConfig(false), RemoteActor, Ordinary))
    .expect(state.delivery == NotDelivered and state.log == [UnknownRecipient] and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantAllowNonRootAnchorSelectionTest = init
    .then(mutantAllowNonRootAnchorSelection).expect(not(onlyTrustedSelectionsWhenUntrusted))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAllowChildOfTrustedPathTest = init
    .then(mutantAllowChildOfTrustedPath).expect(not(onlyTrustedSelectionsWhenUntrusted))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAllowHarmfulInSelectionTest = init
    .then(mutantAllowHarmfulInSelection).expect(not(onlyTrustedSelectionsWhenUntrusted))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLogReceiveIgnoringDebugFlagTest = init
    .then(mutantLogReceiveIgnoringDebugFlag).expect(not(noReceivedEntryWithoutDebugLogging))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForwardRemoteWhenUntrustedTest = init
    .then(mutantForwardRemoteWhenUntrusted).expect(not(remoteActorIsUnknownWhenUntrusted))
}
