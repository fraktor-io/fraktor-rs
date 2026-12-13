# SPDX-License-Identifier: Apache-2.0
"""Static tables and regexes for ledger/tools/recount_supplement.py."""

import collections
import re

TESTKIT_LIKE = {
    "testkit",
    "actor-testkit-typed",
    "stream-testkit",
    "persistence-testkit",
    "multi-node-testkit",
    "persistence-tck",
}

Capability = collections.namedtuple("Capability", "group name pattern tier in_baseline")

STREAM_TESTKIT = "stream testkit (TestSubscriber/TestPublisher/TestSink/TestSource)"
JAVA_SERIALIZATION = "Java 直列化 (JavaSerializer/ObjectOutputStream/ObjectInputStream)"

CAPABILITIES = [
    Capability("基底 fixture", "extends PekkoSpec", r"extends\s+PekkoSpec\b", None, False),
    Capability("基底 fixture", "extends StreamSpec", r"extends\s+StreamSpec\b", None, False),
    Capability("基底 fixture", "ActorTestKit 系", r"\b(ScalaTestWithActorTestKit|ActorTestKit)\b", None, False),
    Capability("classic", "PekkoSpec", r"\bPekkoSpec\b", 1, False),
    Capability("classic", "TestKit", r"\bTestKit(Base)?\b", 1, True),
    Capability("classic", "testActor", r"\btestActor\b", 1, False),
    Capability("classic", "ImplicitSender", r"\bImplicitSender\b", 1, False),
    Capability("classic", "DefaultTimeout", r"\bDefaultTimeout\b", 1, False),
    Capability("classic", "expectMsg*", r"\bexpectMsg\w*\b", 1, True),
    Capability("classic", "expectNoMessage", r"\bexpectNoMessage\b", 1, True),
    Capability("classic", "TestProbe", r"\bTestProbe\b", 1, True),
    Capability("classic", "expectTerminated", r"\bexpectTerminated\b", 1, False),
    Capability("classic", "lastSender", r"\blastSender\b", 1, False),
    Capability("classic", "EventFilter", r"\b(EventFilter|filterEvents|filterException)\b", 2, False),
    Capability("classic", "TestLatch", r"\bTestLatch\b", 2, True),
    Capability("classic", "within", r"\bwithin\(", 2, True),
    Capability("classic", "awaitAssert", r"\bawaitAssert\b", 2, False),
    Capability("classic", "awaitCond", r"\bawaitCond\b", 2, False),
    Capability("classic", "fishForMessage", r"\bfishForMessage\b", 2, False),
    Capability("classic", "receiveWhile", r"\breceiveWhile\b", 2, False),
    Capability("classic", "receiveN", r"\breceiveN\b", 2, False),
    Capability("classic", "receiveOne", r"\breceiveOne\b", 2, False),
    Capability("classic", "ignoreMsg", r"\bignoreMsg\b", 2, False),
    Capability("classic", "TestActorRef", r"\bTestActorRef\b", 3, True),
    Capability("classic", "TestFSMRef", r"\bTestFSMRef\b", 3, False),
    Capability("classic", "CallingThreadDispatcher", r"\bCallingThreadDispatcher\b", 3, False),
    Capability("classic", "TestBarrier", r"\bTestBarrier\b", 3, True),
    Capability("classic", "setAutoPilot", r"\bsetAutoPilot\b", 3, False),
    Capability("typed", "expectMessage 系 (typed)", r"\bexpectMessage(Type|Class)?\b", None, False),
    Capability("typed", "receiveMessage 系 (typed)", r"\breceiveMessages?\b", None, False),
    Capability("typed", "BehaviorTestKit", r"\bBehaviorTestKit\b", None, False),
    Capability("typed", "TestInbox", r"\bTestInbox\b", None, False),
    Capability("typed", "LoggingTestKit 系", r"\b(LoggingTestKit|LoggingEventFilter)\b", None, False),
    Capability("typed", "LogCapturing", r"\bLogCapturing\b", None, False),
    Capability("typed", "ManualTime", r"\bManualTime\b", None, False),
    Capability("stream", STREAM_TESTKIT, r"\b(TestSubscriber|TestPublisher|TestSink|TestSource)\b", None, False),
    Capability("その他", JAVA_SERIALIZATION, r"\b(JavaSerializer|ObjectOutputStream|ObjectInputStream)\b", None, False),
]
PATTERNS = {c.name: re.compile(c.pattern) for c in CAPABILITIES}
TIER_NAMES = {tier: {c.name for c in CAPABILITIES if c.tier == tier} for tier in (1, 2, 3)}

REPORT_ORDER = [
    "extends PekkoSpec",
    "extends StreamSpec",
    "ActorTestKit 系",
    "expectMessage 系 (typed)",
    "receiveMessage 系 (typed)",
    STREAM_TESTKIT,
    JAVA_SERIALIZATION,
    "EventFilter",
    "expectTerminated",
    "testActor",
    "ImplicitSender",
    "awaitAssert",
    "TestProbe",
    "expectMsg*",
    "TestLatch",
    "TestActorRef",
    "CallingThreadDispatcher",
]
MODULE_MATRIX = [
    ("PekkoSpec 継承", "extends PekkoSpec"),
    ("StreamSpec 継承", "extends StreamSpec"),
    ("ActorTestKit 系", "ActorTestKit 系"),
    ("EventFilter 系", "EventFilter"),
    ("testActor", "testActor"),
    ("expectTerminated", "expectTerminated"),
    ("expectMessage 系", "expectMessage 系 (typed)"),
    ("stream testkit", STREAM_TESTKIT),
]
