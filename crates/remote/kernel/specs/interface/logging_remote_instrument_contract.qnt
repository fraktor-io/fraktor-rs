// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the log tells of the sizes of sent messages when `log-frame-size-exceeding` is set: the first
// message of a class that reaches the threshold, and then each one more than 10% above the size that was
// logged last for its class.
//
// The model has two classes of messages and four sizes around a threshold of 10. The smallest one is below
// the threshold. The first message of 10 raises the maximum of its class to 11, so that 11 meets the
// maximum exactly and 12 is above it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:109-187, remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:470-480
// spec: remote/src/test/scala/org/apache/pekko/remote/MessageLoggingSpec.scala:87-105
// Differences: none.
//
// Left out: the retries of `check` (:144-156). An encoder calls its own instrument on one thread
// (RemoteInstrument.scala:42-45), so no other call changes the maximum in between.
module logging_remote_instrument_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:118
  pure val THRESHOLD = 10

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:136-139
  type MessageClass = Text | Number

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:122
  type Maximum = NoMaximum | AtMost(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:122
  type Maxima = { text: Maximum, number: Maximum }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:129-134
  type Message = { class: MessageClass, bytes: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:146-152
  type Entry = Silent | PayloadSize(Message) | NewMaximumPayloadSize(Message)

  // fraktor-added: the message of the last step.
  type Last = NothingSent | Sent(Message)

  // `before` is the maximum of the class of the last message just before it was sent, and `entry` what the
  // log told of it.
  // fraktor-added: one record for the instrument and its last call.
  type State = { maxima: Maxima, last: Last, before: Maximum, entry: Entry }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:122
  pure val initial: State = {
    maxima: { text: NoMaximum, number: NoMaximum }, last: NothingSent, before: NoMaximum, entry: Silent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:145
  pure def maximumOf(maxima: Maxima, class: MessageClass): Maximum = match class {
    | Text => maxima.text
    | Number => maxima.number
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:147-151
  pure def withMaximum(maxima: Maxima, class: MessageClass, maximum: Maximum): Maxima = match class {
    | Text => { ...maxima, text: maximum }
    | Number => { ...maxima, number: maximum }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:141-142
  pure def maximumAfter(bytes: int): int = bytes * 11 / 10

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:135-155
  pure def entryFor(maximum: Maximum, message: Message): Entry =
    if (message.bytes < THRESHOLD) Silent
    else match maximum {
      | NoMaximum => PayloadSize(message)
      | AtMost(max) => if (message.bytes > max) NewMaximumPayloadSize(message) else Silent
    }

  // fraktor-added: the state after the log told `entry` of `message`.
  pure def told(s: State, message: Message, entry: Entry): State = {
    maxima: if (entry == Silent) s.maxima
      else s.maxima.withMaximum(message.class, AtMost(maximumAfter(message.bytes))),
    last: Sent(message),
    before: s.maxima.maximumOf(message.class),
    entry: entry,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:470-480
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:129-158
  action sendOne(message: Message): bool =
    state' = told(state, message, entryFor(state.maxima.maximumOf(message.class), message))

  // fraktor-added: any message of the two classes.
  action send: bool = {
    nondet class = Set(Text, Number).oneOf()
    nondet bytes = Set(9, 10, 11, 12).oneOf()
    sendOne({ class: class, bytes: bytes })
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send }

  // fraktor-added: negative control, a message below the threshold is logged.
  action mutantLogsBelowThreshold: bool = {
    val message = { class: Text, bytes: 9 }
    all {
      state.maxima.maximumOf(Text) == NoMaximum,
      state' = told(state, message, PayloadSize(message)),
    }
  }

  // fraktor-added: negative control, a message that only meets the maximum of its class is logged.
  action mutantLogsAtMaximum: bool = {
    val message = { class: Text, bytes: 11 }
    all {
      state.maxima.maximumOf(Text) == AtMost(11),
      state' = told(state, message, NewMaximumPayloadSize(message)),
    }
  }

  // fraktor-added: negative control, a class is measured against the maximum of the other class.
  action mutantMixesClasses: bool = {
    val message = { class: Number, bytes: 10 }
    all {
      state.maxima.maximumOf(Text) != NoMaximum,
      state.maxima.maximumOf(Number) == NoMaximum,
      state' = told(state, message, entryFor(state.maxima.maximumOf(Text), message)),
    }
  }

  // fraktor-added: next-state relation with the first negative control.
  action mutantLogsBelowThresholdStep: bool = any { send, mutantLogsBelowThreshold }

  // fraktor-added: next-state relation with the second negative control.
  action mutantLogsAtMaximumStep: bool = any { send, mutantLogsAtMaximum }

  // fraktor-added: next-state relation with the third negative control.
  action mutantMixesClassesStep: bool = any { send, mutantMixesClasses }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:135
  val smallMessagesAreSilent: bool = match state.last {
    | Sent(message) => message.bytes < THRESHOLD implies state.entry == Silent
    | NothingSent => state.entry == Silent
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:146-148
  val firstLargeMessageIsLogged: bool = match state.last {
    | Sent(message) =>
        (state.entry == PayloadSize(message)) iff (message.bytes >= THRESHOLD and state.before == NoMaximum)
    | NothingSent => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:150-152
  val onlyAGrowthIsLoggedAgain: bool = match state.last {
    | Sent(message) => (state.entry == NewMaximumPayloadSize(message)) iff match state.before {
        | AtMost(max) => message.bytes >= THRESHOLD and message.bytes > max
        | NoMaximum => false
      }
    | NothingSent => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:135-155
  val invariant: bool = and { smallMessagesAreSilent, firstLargeMessageIsLogged, onlyAGrowthIsLoggedAgain }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/MessageLoggingSpec.scala:87-105
  run logIncreasingMessageSizesTest = init
    .then(sendOne({ class: Text, bytes: 10 }))
    .expect(state.entry == PayloadSize({ class: Text, bytes: 10 }) and invariant)
    .then(sendOne({ class: Text, bytes: 12 }))
    .expect(state.entry == NewMaximumPayloadSize({ class: Text, bytes: 12 }) and invariant)
    .then(sendOne({ class: Text, bytes: 12 })).expect(state.entry == Silent and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:135-150
  run boundariesTest = init
    .then(sendOne({ class: Text, bytes: 9 })).expect(state.maxima == initial.maxima and invariant)
    .then(sendOne({ class: Text, bytes: 10 })).expect(state.maxima.maximumOf(Text) == AtMost(11) and invariant)
    .then(sendOne({ class: Text, bytes: 11 }))
    .expect(state.entry == Silent and state.maxima.maximumOf(Text) == AtMost(11) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:122-139
  run classesHaveTheirOwnMaximumTest = init
    .then(sendOne({ class: Text, bytes: 12 })).then(sendOne({ class: Number, bytes: 10 }))
    .expect(state.entry == PayloadSize({ class: Number, bytes: 10 }) and invariant)
    .then(sendOne({ class: Text, bytes: 12 })).expect(state.entry == Silent and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantLogsBelowThresholdTest = init.then(mutantLogsBelowThreshold).expect(not(smallMessagesAreSilent))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLogsAtMaximumTest = init
    .then(sendOne({ class: Text, bytes: 10 })).then(mutantLogsAtMaximum).expect(not(onlyAGrowthIsLoggedAgain))

  // fraktor-added: the negative control breaks the invariant.
  run mutantMixesClassesTest = init
    .then(sendOne({ class: Text, bytes: 10 })).then(mutantMixesClasses).expect(not(firstLargeMessageIsLogged))
}
