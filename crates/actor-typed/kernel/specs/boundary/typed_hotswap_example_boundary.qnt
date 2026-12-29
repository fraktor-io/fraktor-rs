// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The mood actor `hot_swap` and the actor `swapper` of the `typed_hotswap_become` example, as those who send
// them messages see them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: docs/src/test/scala/docs/actor/ActorDocSpec.scala:264-278, docs/src/test/scala/docs/actor/ActorDocSpec.scala:567-584
// spec: docs/src/test/scala/docs/actor/ActorDocSpec.scala:587-589
// Differences: the typed swapper keeps the previous behavior as a value, as typed actors have no `unbecome`
// (docs/src/main/paradox/typed/from-classic.md:171-172), and the actors get typed messages with a `reply_to`.
//
// Actions and what the replay sends:
// - `foo`, `bar` -> `MoodCommand::Foo`, `MoodCommand::Bar`
// - `swap` -> `Swap`
// - `idle` -> nothing. The actors wait, so the model never runs out of steps.
module typed_hotswap_example_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:569-583
  type Mood = Undecided | Angry | Happy

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:571-582
  type Command = Foo | Bar

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:571-576
  type Answer = Silent | AlreadyAngry | AlreadyHappy

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:272-275
  type Word = NoWord | Hi | Ho

  // fraktor-added: the answer to the last step, and the last word of the swapper. `broken` notes a broken promise.
  type Contract = { answer: Answer, word: Word, broken: bool }

  // fraktor-added: nobody has sent a message.
  pure val initial: Contract = { answer: Silent, word: NoWord, broken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:571-582
  pure def moodAfter(command: Command): Mood = match command {
    | Foo => Angry
    | Bar => Happy
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:571-576
  pure def answerIn(mood: Mood, command: Command): Answer =
    if (mood != moodAfter(command)) Silent
    else if (mood == Angry) AlreadyAngry
    else AlreadyHappy

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:571-582
  pure def tells(c: Contract, old: Mood, command: Command, new: Mood, answer: Answer): Contract = {
    answer: answer,
    word: c.word,
    broken: c.broken or new != moodAfter(command) or answer != answerIn(old, command),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:285-290
  pure def swaps(c: Contract, word: Word): Contract =
    { answer: Silent, word: word, broken: c.broken or word != (if (c.word == Hi) Ho else Hi) }

  // fraktor-added: a step without a message gets no answer.
  pure def waits(c: Contract): Contract = { ...c, answer: Silent }

  // fraktor-added: no promise is broken, and an answer names the mood of the actor.
  pure def contractHolds(c: Contract, mood: Mood): bool = and {
    not(c.broken),
    c.answer == AlreadyAngry implies mood == Angry,
    c.answer == AlreadyHappy implies mood == Happy,
  }
}

module typed_hotswap_example_boundary {
  import typed_hotswap_example_rules as contract

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:270-277
  type Top = Plain | Pushed

  // fraktor-added: the mood of `hot_swap`, the behavior of `swapper`, and what their users have seen.
  type State = { mood: contract::Mood, top: Top, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:270-272
  pure val initial: State = { mood: contract::Undecided, top: Plain, seen: contract::initial }

  // fraktor-added: `hot_swap` has taken `command`.
  pure def told(s: State, command: contract::Command, mood: contract::Mood, answer: contract::Answer): State =
    { mood: mood, top: s.top, seen: contract::tells(s.seen, s.mood, command, mood, answer) }

  // fraktor-added: `swapper` has said `word`.
  pure def said(s: State, word: contract::Word, top: Top): State =
    { mood: s.mood, top: top, seen: contract::swaps(s.seen, word) }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:571-581
  action foo: bool = state' = match state.mood {
    | Undecided => told(state, contract::Foo, contract::Angry, contract::Silent)
    | Angry => told(state, contract::Foo, contract::Angry, contract::AlreadyAngry)
    | Happy => told(state, contract::Foo, contract::Angry, contract::Silent)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:572-582
  action bar: bool = state' = match state.mood {
    | Undecided => told(state, contract::Bar, contract::Happy, contract::Silent)
    | Angry => told(state, contract::Bar, contract::Happy, contract::Silent)
    | Happy => told(state, contract::Bar, contract::Happy, contract::AlreadyHappy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:270-277
  action swap: bool = state' = match state.top {
    | Plain => said(state, contract::Hi, Pushed)
    | Pushed => said(state, contract::Ho, Plain)
  }

  // fraktor-added: nobody sends a message.
  action idle: bool = state' = { ...state, seen: contract::waits(state.seen) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { foo, bar, swap, idle }

  // fraktor-added: negative control, the actor without a mood answers `Foo`.
  action mutantFirstCommandAnswers: bool = all {
    state.mood == contract::Undecided,
    state' = told(state, contract::Foo, contract::Angry, contract::AlreadyAngry),
  }

  // fraktor-added: next-state relation with `mutantFirstCommandAnswers`.
  action mutantFirstCommandAnswersStep: bool = any { swap, mutantFirstCommandAnswers }

  // fraktor-added: negative control, `Bar` leaves the actor angry.
  action mutantAngryIgnoresBar: bool = all {
    state.mood == contract::Angry,
    state' = told(state, contract::Bar, contract::Angry, contract::Silent),
  }

  // fraktor-added: next-state relation with `mutantAngryIgnoresBar`.
  action mutantAngryIgnoresBarStep: bool = any { foo, mutantAngryIgnoresBar }

  // fraktor-added: negative control, `Foo` leaves the actor happy.
  action mutantHappyIgnoresFoo: bool = all {
    state.mood == contract::Happy,
    state' = told(state, contract::Foo, contract::Happy, contract::Silent),
  }

  // fraktor-added: next-state relation with `mutantHappyIgnoresFoo`.
  action mutantHappyIgnoresFooStep: bool = any { bar, mutantHappyIgnoresFoo }

  // fraktor-added: negative control, the change to the happy mood gets a reply.
  action mutantChangeAnswers: bool = all {
    state.mood == contract::Angry,
    state' = told(state, contract::Bar, contract::Happy, contract::AlreadyHappy),
  }

  // fraktor-added: next-state relation with `mutantChangeAnswers`.
  action mutantChangeAnswersStep: bool = any { foo, mutantChangeAnswers }

  // fraktor-added: negative control, the angry actor does not answer a second `Foo`.
  action mutantAngryKeepsSilent: bool = all {
    state.mood == contract::Angry,
    state' = told(state, contract::Foo, contract::Angry, contract::Silent),
  }

  // fraktor-added: next-state relation with `mutantAngryKeepsSilent`.
  action mutantAngryKeepsSilentStep: bool = any { foo, mutantAngryKeepsSilent }

  // fraktor-added: negative control, the happy actor gives the reply of the angry one.
  action mutantHappyAnswersAngrily: bool = all {
    state.mood == contract::Happy,
    state' = told(state, contract::Bar, contract::Happy, contract::AlreadyAngry),
  }

  // fraktor-added: next-state relation with `mutantHappyAnswersAngrily`.
  action mutantHappyAnswersAngrilyStep: bool = any { bar, mutantHappyAnswersAngrily }

  // fraktor-added: negative control, the swapper does not take the behavior that says `Ho`.
  action mutantSwapperKeepsHi: bool = all {
    state.top == Pushed,
    state' = said(state, contract::Hi, Pushed),
  }

  // fraktor-added: next-state relation with `mutantSwapperKeepsHi`.
  action mutantSwapperKeepsHiStep: bool = any { swap, mutantSwapperKeepsHi }

  // fraktor-added: negative control, the swapper does not return to the previous behavior.
  action mutantSwapperKeepsHo: bool = all {
    all { state.top == Plain, state.seen.word == contract::Ho },
    state' = said(state, contract::Ho, Plain),
  }

  // fraktor-added: next-state relation with `mutantSwapperKeepsHo`.
  action mutantSwapperKeepsHoStep: bool = any { swap, mutantSwapperKeepsHo }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.mood),
    (state.top == Pushed) == (state.seen.word == contract::Hi),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:568-584
  run onlyTheCurrentMoodAnswersTest = init
    .then(foo).expect(state.mood == contract::Angry and state.seen.answer == contract::Silent and invariant)
    .then(foo).expect(state.seen.answer == contract::AlreadyAngry and invariant)
    .then(bar).expect(state.mood == contract::Happy and state.seen.answer == contract::Silent and invariant)
    .then(bar).expect(state.seen.answer == contract::AlreadyHappy and invariant)
    .then(foo).expect(state.mood == contract::Angry and state.seen.answer == contract::Silent and invariant)
    .then(idle).expect(state.mood == contract::Angry and state.seen.answer == contract::Silent and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/actor/ActorDocSpec.scala:285-290
  run swapperAlternatesTest = init
    .then(swap).expect(state.seen.word == contract::Hi and invariant)
    .then(swap).expect(state.seen.word == contract::Ho and invariant)
    .then(swap).expect(state.seen.word == contract::Hi and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantFirstCommandAnswers).expect(not(invariant))
    .then(init).then(foo).then(mutantAngryIgnoresBar).expect(not(invariant))
    .then(init).then(bar).then(mutantHappyIgnoresFoo).expect(not(invariant))
    .then(init).then(foo).then(mutantChangeAnswers).expect(not(invariant))
    .then(init).then(foo).then(mutantAngryKeepsSilent).expect(not(invariant))
    .then(init).then(bar).then(mutantHappyAnswersAngrily).expect(not(invariant))
    .then(init).then(swap).then(mutantSwapperKeepsHi).expect(not(invariant))
    .then(init).then(swap).then(swap).then(mutantSwapperKeepsHo).expect(not(invariant))
}
