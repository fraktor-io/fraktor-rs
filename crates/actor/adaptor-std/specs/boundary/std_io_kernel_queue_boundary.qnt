// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the group of sockets owes to a selector on a host whose kernel keeps what it was asked for: the kernel
// waits for exactly what was asked, and what it refused for lack of memory is asked for again within 10 ms.
//
// One socket with its two sides. Input is a read or an accept, and output is a write or the end of a connect. A
// wait first hands over what has changed since the last one, one change for each side. The kernel answers each
// change with a receipt. An answer without a receipt says that the kernel has not looked at the change. The
// socket always has room for output.
//
// The replay plays the walks on the rules of `fraktor_actor_domain::io::host::HostWaits` on every host, and on an Apple
// host on `SocketSet` with a real queue of the kernel as well
// (`crates/actor/adaptor-std/src/io/sys/host_waits_mbt_test.rs`). No test can take the memory of the kernel away,
// so the replay writes the receipts of a refused change itself.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:163-191, actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250, actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-288
// spec: no counterpart.
// Differences: none.
module std_io_kernel_queue_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:159
  type Sides = { input: bool, output: bool }

  // fraktor-added: what the selector asked for, what the kernel waits for, and whether a change is left over.
  type Contract = { waits: Sides, hosted: Sides, isLeft: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  pure def contractHolds(c: Contract): bool = c.hosted == c.waits or c.isLeft
}

module std_io_kernel_queue_boundary {
  import std_io_kernel_queue_rules.*

  // fraktor-added: what the kernel has to be told about one side.
  type Change = Keep | Add | Remove

  // fraktor-added: what the kernel says to a change. `Refused` is a receipt with an error.
  type Answer = Accepted | Refused | Missing

  // fraktor-added: the longest that a wait may last. `NotWaited` says that the last step was no wait.
  type Limit = NotWaited | AsAsked | Retry

  // fraktor-added: the answers to the changes of both sides.
  type Answers = { input: Answer, output: Answer }

  // fraktor-added: one record for the group, the kernel and the peer. `held` is what the group believes that the
  // kernel waits for, and `hosted` is what it does wait for. `told` is what the last wait has found.
  type State = {
    waits: Sides,
    held: Sides,
    hosted: Sides,
    isChanged: bool,
    hasInput: bool,
    told: Sides,
    limit: Limit,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a socket that nobody waits for.
  pure val initial: State = {
    waits: { input: false, output: false },
    held: { input: false, output: false },
    hosted: { input: false, output: false },
    isChanged: false,
    hasInput: false,
    told: { input: false, output: false },
    limit: NotWaited,
  }

  // fraktor-added: the kernel is told of a side only when it waits for something else than what was asked.
  pure def change(isAsked: bool, isHeld: bool): Change =
    if (isAsked == isHeld) Keep else if (isAsked) Add else Remove

  // fraktor-added: a refused removal says that the kernel had nothing to remove.
  pure def isDone(wanted: Change, answer: Answer): bool = match wanted {
    | Keep => true
    | Add => answer == Accepted
    | Remove => answer != Missing
  }

  // fraktor-added: what the group believes of a side after the answer.
  pure def heldAfter(isHeld: bool, wanted: Change, answer: Answer): bool =
    if (wanted != Keep and isDone(wanted, answer)) wanted == Add else isHeld

  // fraktor-added: a wait looks again soon while a change is left over, and lasts as long as it may otherwise.
  pure def limitOf(isLeft: bool): Limit = if (isLeft) Retry else AsAsked

  // fraktor-added: what the kernel has to be told of the input.
  pure def inputChange(s: State): Change = change(s.waits.input, s.held.input)

  // fraktor-added: what the kernel has to be told of the output.
  pure def outputChange(s: State): Change = change(s.waits.output, s.held.output)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  pure def asked(s: State, waits: Sides): State = {
    ...s,
    waits: waits,
    isChanged: s.isChanged or waits != s.waits,
    told: { input: false, output: false },
    limit: NotWaited,
  }

  // fraktor-added: the kernel gets every change and answers it. It does what it does not refuse.
  pure def handedOver(s: State, answers: Answers): State = {
    val isLeft = not(isDone(inputChange(s), answers.input)) or not(isDone(outputChange(s), answers.output))
    {
      ...s,
      held: {
        input: heldAfter(s.held.input, inputChange(s), answers.input),
        output: heldAfter(s.held.output, outputChange(s), answers.output),
      },
      hosted: {
        input: heldAfter(s.hosted.input, inputChange(s), answers.input),
        output: heldAfter(s.hosted.output, outputChange(s), answers.output),
      },
      isChanged: isLeft,
      limit: limitOf(isLeft),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:171-172
  pure def found(s: State): State = {
    val told = { input: s.hosted.input and s.hasInput, output: s.hosted.output }
    {
      ...s,
      waits: { input: s.waits.input and not(told.input), output: s.waits.output and not(told.output) },
      held: { input: s.held.input and not(told.input), output: s.held.output and not(told.output) },
      hosted: { input: s.hosted.input and not(told.input), output: s.hosted.output and not(told.output) },
      told: told,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:163-191
  pure def waited(s: State, answers: Answers): State = found(handedOver(s, answers))

  // fraktor-added: a socket that nobody waits for.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-288
  action askNothing: bool = state' = asked(state, { input: false, output: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  action askInput: bool = state' = asked(state, { input: true, output: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  action askOutput: bool = state' = asked(state, { input: false, output: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  action askBoth: bool = state' = asked(state, { input: true, output: true })

  // fraktor-added: the peer sends a byte.
  action peerSends: bool = all {
    not(state.hasInput),
    state' = { ...state, hasInput: true, told: { input: false, output: false }, limit: NotWaited },
  }

  // fraktor-added: the owner of the socket reads the byte.
  action takeInput: bool = all {
    state.hasInput,
    state' = { ...state, hasInput: false, told: { input: false, output: false }, limit: NotWaited },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:163-191
  action wait: bool = state' = waited(state, { input: Accepted, output: Accepted })

  // fraktor-added: the kernel has no memory for a side that it was not asked for before.
  action waitWithoutMemory: bool = all {
    inputChange(state) == Add or outputChange(state) == Add,
    state' = waited(state, {
      input: if (inputChange(state) == Add) Refused else Accepted,
      output: if (outputChange(state) == Add) Refused else Accepted,
    }),
  }

  // fraktor-added: the kernel has memory for the output alone.
  action waitWithoutMemoryForInput: bool = all {
    inputChange(state) == Add,
    outputChange(state) == Add,
    state' = waited(state, { input: Refused, output: Accepted }),
  }

  // fraktor-added: the kernel has memory for the input alone.
  action waitWithoutMemoryForOutput: bool = all {
    inputChange(state) == Add,
    outputChange(state) == Add,
    state' = waited(state, { input: Accepted, output: Refused }),
  }

  // fraktor-added: the kernel has already forgotten what it is asked to remove, and says so with an error.
  action waitForNothingToRemove: bool = all {
    inputChange(state) == Remove or outputChange(state) == Remove,
    state' = waited(state, {
      input: if (inputChange(state) == Remove) Refused else Accepted,
      output: if (outputChange(state) == Remove) Refused else Accepted,
    }),
  }

  // fraktor-added: the kernel looks at no change and writes no receipt.
  action waitWithoutReceipts: bool = all {
    inputChange(state) != Keep or outputChange(state) != Keep,
    state' = waited(state, { input: Missing, output: Missing }),
  }

  // fraktor-added: the kernel looks at the first change alone. The input comes first.
  action waitWithOneReceipt: bool = all {
    inputChange(state) != Keep,
    outputChange(state) != Keep,
    state' = waited(state, { input: Accepted, output: Missing }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    askNothing,
    askInput,
    askOutput,
    askBoth,
    peerSends,
    takeInput,
    wait,
    waitWithoutMemory,
    waitWithoutMemoryForInput,
    waitWithoutMemoryForOutput,
    waitForNothingToRemove,
    waitWithoutReceipts,
    waitWithOneReceipt,
  }

  // fraktor-added: negative control, a refused request that is not asked for again.
  action mutantForgetRefusal: bool = all {
    inputChange(state) == Add or outputChange(state) == Add,
    val refused = waited(state, { input: Refused, output: Refused })
    state' = { ...refused, isChanged: false, limit: AsAsked },
  }

  // fraktor-added: negative control, a wait that lasts as long as it may although the kernel refused a request.
  action mutantSleepOnRefusal: bool = all {
    inputChange(state) == Add or outputChange(state) == Add,
    state' = { ...waited(state, { input: Refused, output: Refused }), limit: AsAsked },
  }

  // fraktor-added: negative control, a refused request that counts as one that the kernel holds.
  action mutantBelieveRefusal: bool = all {
    inputChange(state) == Add,
    outputChange(state) == Keep,
    val refused = waited(state, { input: Refused, output: Accepted })
    state' = { ...refused, held: { ...refused.held, input: true } },
  }

  // fraktor-added: negative control, a request that was taken back and that the kernel still waits for.
  action mutantKeepWaiting: bool = all {
    inputChange(state) == Remove,
    outputChange(state) == Keep,
    not(state.hasInput),
    state' = { ...waited(state, { input: Missing, output: Accepted }), isChanged: false, limit: AsAsked },
  }

  // fraktor-added: negative control, a removal that is tried again although the kernel has nothing to remove.
  action mutantRemoveAgain: bool = all {
    inputChange(state) == Remove,
    outputChange(state) == Keep,
    not(state.hasInput),
    val gone = waited(state, { input: Refused, output: Accepted })
    state' = { ...gone, held: { ...gone.held, input: true }, isChanged: true, limit: Retry },
  }

  // fraktor-added: negative control, a change without a receipt that counts as done.
  action mutantBelieveSilence: bool = all {
    inputChange(state) == Add,
    outputChange(state) == Keep,
    val silent = waited(state, { input: Missing, output: Accepted })
    state' = { ...silent, held: { ...silent.held, input: true }, isChanged: false, limit: AsAsked },
  }

  // fraktor-added: negative control, a request that goes on after the kernel has told of it.
  action mutantTellAgain: bool = all {
    state.waits.input,
    state.held.input,
    state.hasInput,
    val told = waited(state, { input: Accepted, output: Accepted })
    state' = { ...told, waits: { ...told.waits, input: true }, held: { ...told.held, input: true } },
  }

  // fraktor-added: the step of a negative control.
  action mutantStepForgetRefusal: bool = any { step, mutantForgetRefusal }

  // fraktor-added: the step of a negative control.
  action mutantStepSleepOnRefusal: bool = any { step, mutantSleepOnRefusal }

  // fraktor-added: the step of a negative control.
  action mutantStepBelieveRefusal: bool = any { step, mutantBelieveRefusal }

  // fraktor-added: the step of a negative control.
  action mutantStepKeepWaiting: bool = any { step, mutantKeepWaiting }

  // fraktor-added: the step of a negative control.
  action mutantStepRemoveAgain: bool = any { step, mutantRemoveAgain }

  // fraktor-added: the step of a negative control.
  action mutantStepBelieveSilence: bool = any { step, mutantBelieveSilence }

  // fraktor-added: the step of a negative control.
  action mutantStepTellAgain: bool = any { step, mutantTellAgain }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-250
  val contractKept: bool =
    contractHolds({ waits: state.waits, hosted: state.hosted, isLeft: state.isChanged })

  // fraktor-added: the group is never wrong about what the kernel waits for.
  val theGroupKnowsTheKernel: bool = state.held == state.hosted

  // fraktor-added: a wait lasts as long as it may only when the kernel waits for all that was asked, and looks
  // again soon only when a change is left over.
  val aRefusalIsTriedAgainSoon: bool = and {
    state.limit == AsAsked implies (not(state.isChanged) and state.hosted == state.waits),
    state.limit == Retry implies state.isChanged,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172
  val whatIsToldEnds: bool = and {
    state.told.input implies not(state.waits.input or state.held.input or state.hosted.input),
    state.told.output implies not(state.waits.output or state.held.output or state.hosted.output),
  }

  // fraktor-added: every rule of the model.
  val invariant: bool = and {
    contractKept,
    theGroupKnowsTheKernel,
    aRefusalIsTriedAgainSoon,
    whatIsToldEnds,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:163-191
  run aRequestIsToldOnceTest = init.then(askInput).then(wait)
    .expect(state.hosted.input and not(state.told.input) and state.limit == AsAsked and invariant)
    .then(peerSends).then(wait).expect(state.told.input and not(state.hosted.input) and invariant)
    .then(wait).expect(not(state.told.input) and invariant)

  // fraktor-added: a refused request stays with the group, which asks again at the next wait.
  run aRefusedRequestIsAskedAgainTest = init.then(askInput).then(peerSends).then(waitWithoutMemory)
    .expect(state.isChanged and state.limit == Retry and not(state.told.input) and invariant)
    .then(waitWithoutMemory).expect(state.isChanged and state.limit == Retry and invariant)
    .then(wait).expect(state.told.input and not(state.isChanged) and state.limit == AsAsked and invariant)

  // fraktor-added: a refusal of one side leaves the other one alone.
  run theOtherSideIsToldTest = init.then(askBoth).then(peerSends).then(waitWithoutMemoryForInput)
    .expect(state.told == { input: false, output: true } and state.limit == Retry and invariant)
    .then(askBoth).then(waitWithoutMemoryForOutput)
    .expect(state.told == { input: true, output: false } and state.limit == Retry and invariant)

  // fraktor-added: a request that is taken back before the next wait costs the kernel nothing.
  run aRequestThatIsTakenBackIsGoneTest = init.then(askInput).then(askNothing)
    .expect(state.isChanged and inputChange(state) == Keep and invariant)
    .then(wait).expect(not(state.isChanged) and state.hosted == state.waits and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-288
  run theKernelForgetsWhatIsTakenBackTest = init.then(askInput).then(wait).then(askNothing)
    .expect(state.hosted.input and state.isChanged and invariant)
    .then(waitForNothingToRemove).expect(not(state.hosted.input) and not(state.isChanged) and invariant)

  // fraktor-added: a change without a receipt is left for the next wait, whether it adds or removes.
  run aChangeWithoutAReceiptIsLeftTest = init.then(askBoth).then(waitWithOneReceipt)
    .expect(state.hosted == { input: true, output: false } and state.limit == Retry and invariant)
    .then(askNothing).then(waitWithoutReceipts)
    .expect(state.hosted.input and state.limit == Retry and invariant)
    .then(wait).expect(not(state.hosted.input) and state.limit == AsAsked and invariant)

  // fraktor-added: a negative control breaks the invariant.
  run mutantForgetRefusalTest = init.then(askInput).then(mutantForgetRefusal)
    .expect(not(contractKept) and not(aRefusalIsTriedAgainSoon))

  // fraktor-added: a negative control breaks the invariant.
  run mutantSleepOnRefusalTest = init.then(askInput).then(mutantSleepOnRefusal)
    .expect(not(aRefusalIsTriedAgainSoon) and contractKept)

  // fraktor-added: a negative control breaks the invariant.
  run mutantBelieveRefusalTest = init.then(askInput).then(mutantBelieveRefusal)
    .expect(not(theGroupKnowsTheKernel))

  // fraktor-added: a negative control breaks the invariant.
  run mutantKeepWaitingTest = init.then(askInput).then(wait).then(askNothing).then(mutantKeepWaiting)
    .expect(not(contractKept))

  // fraktor-added: a negative control breaks the invariant.
  run mutantRemoveAgainTest = init.then(askInput).then(wait).then(askNothing).then(mutantRemoveAgain)
    .expect(not(theGroupKnowsTheKernel))

  // fraktor-added: a negative control breaks the invariant.
  run mutantBelieveSilenceTest = init.then(askInput).then(mutantBelieveSilence)
    .expect(not(contractKept) and not(theGroupKnowsTheKernel))

  // fraktor-added: a negative control breaks the invariant.
  run mutantTellAgainTest = init.then(askInput).then(wait).then(peerSends).then(mutantTellAgain)
    .expect(not(whatIsToldEnds))
}
