# SPDX-License-Identifier: Apache-2.0
"""Witness predicates for scripts/quint_fsm_timing_cases.py."""

WITNESSES = {
    "wOrdinaryArmsAfter": 'lastAction == "ordinary" and lastOverride == OverrideAfter and liveSid != -1',
    "wOrdinaryInfinite": 'lastAction == "ordinary" and lastOverride == OverrideInfinite',
    "wOrdinaryArmsDefault": 'lastAction == "ordinary" and lastOverride == NoOverride and liveSid != -1',
    "wOrdinaryArmsNothing": 'lastAction == "ordinary" and ValidStates.contains(lastTarget) and liveSid == -1',
    "wOrdinaryNonexistent": 'lastAction == "ordinary" and not(ValidStates.contains(lastTarget))',
    "wOrdinaryReplying": 'lastAction == "ordinaryReplying" and deliveredReplies == [1, 2]',
    "wReplaceWhenUnhandled": 'lastAction == "replaceWhenUnhandled"',
    "wReceiveUnhandled": 'lastAction == "receiveUnhandled"',
    "wStartNew": 'lastAction == "start:new"',
    "wStartReplace": 'lastAction == "start:replace"',
    "wCancelPresent": 'lastAction == "cancel:present"',
    "wCancelAbsent": 'lastAction == "cancel:absent"',
    "wNamedDue": 'lastAction == "namedDue"',
    "wTwoNamedMarksQueued": "namedMarks.length() >= 2",
    "wStateDue": 'lastAction == "stateDue"',
    "wAcceptNamedSingle": 'lastAction == "acceptNamed" and acceptedRepeat == NoName and ValidStates.contains(lastTarget)',
    "wAcceptNamedRepeat": 'lastAction == "acceptNamed" and acceptedRepeat != NoName',
    "wAcceptNamedNonexistent": 'lastAction == "acceptNamed" and not(ValidStates.contains(lastTarget))',
    "wDropNamedInstance": 'lastAction == "dropNamed:inst"',
    "wDropNamedAbsent": 'lastAction == "dropNamed:absent"',
    "wDropNamedGeneration": 'lastAction == "dropNamed:gen"',
    "wAcceptStateKeep": 'lastAction == "acceptState" and keptAfterMark and ValidStates.contains(lastTarget)',
    "wAcceptStateRearm": 'lastAction == "acceptState" and not(keptAfterMark) and liveSid != -1',
    "wAcceptStateNonexistent": 'lastAction == "acceptState" and not(ValidStates.contains(lastTarget))',
    "wAcceptStateAcrossRestart": 'lastAction == "acceptState" and lastAcceptedStateInst < curInst',
    "wDropStateGeneration": 'lastAction == "dropState:gen"',
    "wRestart": 'lastAction == "restart"',
    "wStop": 'lastAction == "stop"',
    "wStopWithRecordedReason": 'lastAction == "stop" and stopReason == MissingState and timers != Map()',
    "wStopKeepsSlot": 'lastAction == "stop" and stActive',
    "wOldMarksAfterRestart": (
        "curInst > 0 and (stateMarks.indices().exists(i => stateMarks[i].inst < curInst)"
        " or namedMarks.indices().exists(i => namedMarks[i].inst < curInst))"
    ),
    "wNamedAcceptOverQueuedStateMarkRearm": (
        'lastAction == "acceptNamed" and liveSid != -1'
        " and stateMarks.indices().exists(i => stateMarks[i].inst == curInst and stateMarks[i].gen == stateGen - 1)"
    ),
    "wNamedAcceptOverQueuedStateMarkNoArm": (
        'lastAction == "acceptNamed" and liveSid == -1'
        " and stateMarks.indices().exists(i => stateMarks[i].inst == curInst and stateMarks[i].gen == stateGen - 1)"
    ),
}
