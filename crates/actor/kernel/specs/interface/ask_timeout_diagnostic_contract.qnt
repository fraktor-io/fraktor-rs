// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Ask timeout diagnostic fields (target path, timeout duration in milliseconds,
// and sent message type) per Apache Pekko v2.0.0 AskSupport.scala:712-737 and
// AskSpec.scala:94-126.
//
// Each diagnostic field has two distinct valid values (1 and 2) plus 0 for
// absent, so both omission (0) and wrong-value mix-up (1 vs 2) violate the
// corresponding invariant and are rejected by real-path Rust MBT replay.
module ask_timeout_diagnostic {
  pure val noValue: int = 0

  // Target actor identities: 1 = /user/silent-alpha, 2 = /user/silent-beta.
  pure val targetAlpha: int = 1
  pure val targetBeta: int = 2

  // Timeout duration buckets: 1 = short timeout, 2 = long timeout.
  pure val shortTimeout: int = 1
  pure val longTimeout: int = 2

  // Sent message type identities: 1 = &str, 2 = i32.
  pure val textMessage: int = 1
  pure val intMessage: int = 2

  // Ask lifecycle phases.
  pure val phaseIdle: int = 0
  pure val phasePending: int = 1
  pure val phaseTimedOut: int = 2
  pure val phaseReplied: int = 3

  pure def otherValue(v: int): int = if (v == 1) 2 else 1

  var phase: int
  var reqTarget: int
  var reqTimeout: int
  var reqMessageType: int
  var diagTarget: int
  var diagTimeout: int
  var diagMessageType: int

  action init: bool = all {
    phase' = phaseIdle,
    reqTarget' = noValue,
    reqTimeout' = noValue,
    reqMessageType' = noValue,
    diagTarget' = noValue,
    diagTimeout' = noValue,
    diagMessageType' = noValue,
  }

  action startAsk(target: int, timeout: int, msgType: int): bool = all {
    phase == phaseIdle,
    target == targetAlpha or target == targetBeta,
    timeout == shortTimeout or timeout == longTimeout,
    msgType == textMessage or msgType == intMessage,
    phase' = phasePending,
    reqTarget' = target,
    reqTimeout' = timeout,
    reqMessageType' = msgType,
    diagTarget' = noValue,
    diagTimeout' = noValue,
    diagMessageType' = noValue,
  }

  action expireWith(dTarget: int, dTimeout: int, dMsgType: int): bool = all {
    phase == phasePending,
    phase' = phaseTimedOut,
    reqTarget' = reqTarget,
    reqTimeout' = reqTimeout,
    reqMessageType' = reqMessageType,
    diagTarget' = dTarget,
    diagTimeout' = dTimeout,
    diagMessageType' = dMsgType,
  }

  action expire: bool = expireWith(reqTarget, reqTimeout, reqMessageType)

  action reply: bool = all {
    phase == phasePending,
    phase' = phaseReplied,
    reqTarget' = reqTarget,
    reqTimeout' = reqTimeout,
    reqMessageType' = reqMessageType,
    diagTarget' = noValue,
    diagTimeout' = noValue,
    diagMessageType' = noValue,
  }

  action reset: bool = all {
    phase == phaseTimedOut or phase == phaseReplied,
    phase' = phaseIdle,
    reqTarget' = noValue,
    reqTimeout' = noValue,
    reqMessageType' = noValue,
    diagTarget' = noValue,
    diagTimeout' = noValue,
    diagMessageType' = noValue,
  }

  action step: bool = any {
    {
      nondet target = Set(targetAlpha, targetBeta).oneOf()
      nondet timeout = Set(shortTimeout, longTimeout).oneOf()
      nondet msgType = Set(textMessage, intMessage).oneOf()
      startAsk(target, timeout, msgType)
    },
    expire,
    reply,
    reset,
  }

  val pendingHasValidRequest: bool =
    (phase == phasePending or phase == phaseTimedOut or phase == phaseReplied) implies (
      reqTarget != noValue and reqTimeout != noValue and reqMessageType != noValue
    )

  val targetDiagnosticMatches: bool = and {
    phase == phaseTimedOut implies diagTarget == reqTarget,
    phase != phaseTimedOut implies diagTarget == noValue,
  }

  val timeoutDiagnosticMatches: bool = and {
    phase == phaseTimedOut implies diagTimeout == reqTimeout,
    phase != phaseTimedOut implies diagTimeout == noValue,
  }

  val messageTypeDiagnosticMatches: bool = and {
    phase == phaseTimedOut implies diagMessageType == reqMessageType,
    phase != phaseTimedOut implies diagMessageType == noValue,
  }

  val invariant: bool = and {
    pendingHasValidRequest,
    targetDiagnosticMatches,
    timeoutDiagnosticMatches,
    messageTypeDiagnosticMatches,
  }

  // Mutant step actions for Apalache negative-control verification (not in step).
  action mutantDropTargetStep: bool = any {
    step,
    expireWith(noValue, reqTimeout, reqMessageType),
  }

  action mutantWrongTargetStep: bool = any {
    step,
    expireWith(otherValue(reqTarget), reqTimeout, reqMessageType),
  }

  action mutantDropTimeoutStep: bool = any {
    step,
    expireWith(reqTarget, noValue, reqMessageType),
  }

  action mutantWrongTimeoutStep: bool = any {
    step,
    expireWith(reqTarget, otherValue(reqTimeout), reqMessageType),
  }

  action mutantDropMessageTypeStep: bool = any {
    step,
    expireWith(reqTarget, reqTimeout, noValue),
  }

  action mutantWrongMessageTypeStep: bool = any {
    step,
    expireWith(reqTarget, reqTimeout, otherValue(reqMessageType)),
  }

  // Positive runs: each diagnostic field is exercised across both distinct values.
  run targetDiagnosticDistinguishesTargetsTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .expect(phase == phasePending and diagTarget == noValue and invariant)
      .then(expire)
      .expect(phase == phaseTimedOut and diagTarget == targetAlpha and invariant)
      .then(reset)
      .expect(phase == phaseIdle and diagTarget == noValue and invariant)
      .then(startAsk(targetBeta, shortTimeout, textMessage))
      .then(expire)
      .expect(phase == phaseTimedOut and diagTarget == targetBeta and invariant)

  run timeoutDiagnosticDistinguishesDurationsTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .expect(phase == phasePending and diagTimeout == noValue and invariant)
      .then(expire)
      .expect(phase == phaseTimedOut and diagTimeout == shortTimeout and invariant)
      .then(reset)
      .then(startAsk(targetAlpha, longTimeout, textMessage))
      .then(expire)
      .expect(phase == phaseTimedOut and diagTimeout == longTimeout and invariant)

  run messageTypeDiagnosticDistinguishesTypesTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .expect(phase == phasePending and diagMessageType == noValue and invariant)
      .then(expire)
      .expect(phase == phaseTimedOut and diagMessageType == textMessage and invariant)
      .then(reset)
      .then(startAsk(targetAlpha, shortTimeout, intMessage))
      .then(expire)
      .expect(phase == phaseTimedOut and diagMessageType == intMessage and invariant)

  run repliedAskHasNoTimeoutDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(reply)
      .expect(phase == phaseReplied and diagTarget == noValue and diagTimeout == noValue and diagMessageType == noValue and invariant)

  // Negative-control runs: omission and mix-up of each diagnostic field break their invariant.
  run bugDropTargetDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(expireWith(noValue, shortTimeout, textMessage))
      .expect(not(targetDiagnosticMatches))

  run bugWrongTargetDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(expireWith(targetBeta, shortTimeout, textMessage))
      .expect(not(targetDiagnosticMatches))

  run bugDropTimeoutDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(expireWith(targetAlpha, noValue, textMessage))
      .expect(not(timeoutDiagnosticMatches))

  run bugWrongTimeoutDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(expireWith(targetAlpha, longTimeout, textMessage))
      .expect(not(timeoutDiagnosticMatches))

  run bugDropMessageTypeDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(expireWith(targetAlpha, shortTimeout, noValue))
      .expect(not(messageTypeDiagnosticMatches))

  run bugWrongMessageTypeDiagnosticTest =
    init
      .then(startAsk(targetAlpha, shortTimeout, textMessage))
      .then(expireWith(targetAlpha, shortTimeout, intMessage))
      .expect(not(messageTypeDiagnosticMatches))
}
