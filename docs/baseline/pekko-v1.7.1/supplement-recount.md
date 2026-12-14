# Pekko v1.7.1 Fact-Layer Supplement (Recount)

English | [日本語](supplement-recount.ja.md)

This supplement adds measurements absent from the frozen snapshot. None of the frozen files (`ledger.yaml`, `summary.md`, `module-deps.dot`, `brief.md`, `cover-memo.md`, `PROVENANCE.md`) were modified.
Discrepancies with baseline values are documented here without altering the original files.

- Created: 2026-11-11
- Basis: approval item 18 in `docs/decisions/fable-graph-model-proposal.md`
- This supplement is not part of the original archive (`fable-input-fraktor-restart.zip`). It is outside the file mapping table in `PROVENANCE.md`; its origin is recorded in the Provenance section below.

## Values in this supplement are approximations

Every value here comes from mechanical regex recounting. No compilation, semantic analysis, or LLM code reading was performed.

- Capability detection is presence-based: whether a regex matches at least once in the file.
- Matches inside comments, string literals, and import statements are counted.
- Usage inherited through base classes or helpers is invisible. A file that uses a capability indirectly is counted as not using it.
- Granularity is per file. Individual test cases using a capability are not identified.
- `taggedAs` cases count only lines where the case-name string, `taggedAs`, and `in` appear on the same line. Other layouts are missed, so the count is a lower bound.
- "Declares only `abstract class` or `trait`" is judged strictly from declaration syntax in the file.
- Layer classification rests on the presence checks above. A file classified as layer-none may still use `ActorSystem` indirectly.

Accordingly, these figures are triage preparation only. They do not decide node status, node kind, or per-case exclusions; those are decided through triage and human judgment.

## Methodology

- Scope: the 1,262 test class files listed in the baseline `ledger.yaml`.
- The baseline TestKit frequencies count occurrences across all test sources in each module. This supplement counts test class files only, so figures differ even for identically named capabilities (for example, `TestProbe` is 1,756 in the baseline versus 1,717 here).
- Case counts first reproduced the baseline's three patterns (`"..." in`, `test("`, `@Test`) to confirm exact reproducibility, then counted `"..." taggedAs ... in` separately.
- All capability regular expressions appear in the table in section 2.
- Correspondence to the 11 baseline TestKit items: `expectMsg`, `expectMsgPF`, `expectMsgType`, and `expectMsgAnyOf` are grouped under `expectMsg*` (which also covers `expectMsgAllOf` and `expectMsgClass`); `testActorRef` corresponds to `TestActorRef`; `TestKit(identifier)` corresponds to `TestKit`.

## Reproduction

```sh
git clone --depth 1 --branch v1.7.1 https://github.com/apache/pekko.git <checkout>
python3 ledger/tools/recount_supplement.py \
  --baseline docs/baseline/pekko-v1.7.1/ledger.yaml --pekko <checkout> --markdown
```

`ledger/tools/recount_supplement.py --markdown` emits the Japanese report preserved in [supplement-recount.ja.md](supplement-recount.ja.md). The tables below are the English translation of that generated output. To verify the Japanese output matches the generator verbatim (expecting empty diff):

```sh
diff <(sed '1,/^<!-- 以下は生成物 -->$/d' docs/baseline/pekko-v1.7.1/supplement-recount.ja.md) \
     <(python3 ledger/tools/recount_supplement.py \
         --baseline docs/baseline/pekko-v1.7.1/ledger.yaml --pekko <checkout> --markdown)
```

`--baseline` also accepts JSON. See the script docstring for converting without PyYAML.

## Provenance

| Field | Value |
|---|---|
| Pekko | `https://github.com/apache/pekko.git`, tag `v1.7.1`, commit `9a54d1294c3ac7821bbed3c940769c3d5027d1ff` (shallow clone) |
| Baseline ledger | `ledger.yaml`, SHA-256 `f0ab69cb1c7093eeb369cb6a299719f63f09cdf560bf918f8a5a8afad0a401bd` (matches `PROVENANCE.md`) |
| Script | `ledger/tools/recount_supplement.py` (version in the same commit as this supplement) |
| Run date | 2026-11-11 |
| Environment | macOS, Python 3.15.2 |
| Author | Fable (external model), generated under human instruction per approval item 18 |
| Independent verification | Not yet performed at creation time |

<!-- Generated output (translated from supplement-recount.ja.md) -->
## Summary points

- Baseline ledger case counts were reproduced for 1,262 of 1,262 files.
- The baseline ledger omits `taggedAs` cases: 35 files containing 314 cases. Adding them to the ledger total of 7,561 yields 7,875.
- Of the 184 files with 0 cases in the ledger, 14 contain only `taggedAs` cases (198 cases).
- The `EventFilter` family is absent from the baseline TestKit list: 471 occurrences across 116 files.
- The typed `expectMessage` family is absent from the baseline TestKit list: 1,745 occurrences across 155 files.
- The stream testkit family is absent from the baseline TestKit list: 1,996 occurrences across 194 files.

## 1. Case counts

### By module

Only modules with `taggedAs` cases are listed. The Total row covers all modules.

| Module | Ledger cases | With `taggedAs` | Sum |
|---|---|---|---|
| `actor-tests` | 1,363 | 152 | 1,515 |
| `stream-tests` | 2,526 | 72 | 2,598 |
| `remote-tests` | 3 | 31 | 34 |
| `cluster` | 319 | 28 | 347 |
| `remote` | 439 | 10 | 449 |
| `persistence` | 186 | 9 | 195 |
| `actor-typed-tests` | 597 | 8 | 605 |
| `cluster-metrics` | 54 | 2 | 56 |
| `cluster-sharding` | 190 | 1 | 191 |
| `testkit` | 81 | 1 | 82 |
| Total | 7,561 | 314 | 7,875 |

### By tag

Cases carrying multiple tags are counted once per tag.

| Tag | Cases |
|---|---|
| `TimingTest` | 271 |
| `LongRunningTest` | 43 |

### Files containing `taggedAs` cases

| File | Ledger cases | With `taggedAs` |
|---|---|---|
| `actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala` | 0 | 63 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RestartSpec.scala` | 0 | 38 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala` | 2 | 37 |
| `remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala` | 0 | 31 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWithinSpec.scala` | 0 | 16 |
| `cluster/src/test/scala/org/apache/pekko/cluster/JoinConfigCompatCheckerSpec.scala` | 0 | 15 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala` | 2 | 11 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala` | 0 | 10 |
| `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala` | 52 | 10 |
| `cluster/src/test/scala/org/apache/pekko/cluster/MixedProtocolClusterSpec.scala` | 0 | 9 |
| `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala` | 5 | 8 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala` | 3 | 7 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala` | 1 | 7 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorHierarchySpec.scala` | 0 | 6 |
| `persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala` | 1 | 6 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDelaySpec.scala` | 14 | 6 |
| `actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerMTSpec.scala` | 0 | 4 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/TypedActorSpec.scala` | 25 | 3 |
| `cluster/src/test/scala/org/apache/pekko/cluster/testkit/AutoDownSpec.scala` | 6 | 3 |
| `persistence/src/test/scala/org/apache/pekko/persistence/fsm/PersistentFSMSpec.scala` | 9 | 3 |
| `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteWatcherSpec.scala` | 1 | 3 |
| `remote/src/test/scala/org/apache/pekko/remote/classic/RemoteWatcherSpec.scala` | 1 | 3 |
| `remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottlerTransportAdapterSpec.scala` | 0 | 2 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterStressSpec.scala` | 3 | 2 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala` | 8 | 1 |
| `cluster-metrics/src/test/scala/org/apache/pekko/cluster/metrics/EWMASpec.scala` | 6 | 1 |
| `cluster-metrics/src/test/scala/org/apache/pekko/cluster/metrics/MetricsCollectorSpec.scala` | 4 | 1 |
| `cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/JoinConfigCompatCheckShardingSpec.scala` | 0 | 1 |
| `cluster/src/test/scala/org/apache/pekko/cluster/ShutdownAfterJoinSeedNodesSpec.scala` | 0 | 1 |
| `remote/src/test/scala/org/apache/pekko/remote/classic/transport/PekkoProtocolStressTest.scala` | 0 | 1 |
| `remote/src/test/scala/org/apache/pekko/remote/classic/transport/SystemMessageDeliveryStressTest.scala` | 0 | 1 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldAsyncSpec.scala` | 20 | 1 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala` | 8 | 1 |
| `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowThrottleSpec.scala` | 22 | 1 |
| `testkit/src/test/scala/org/apache/pekko/testkit/TestTimeSpec.scala` | 2 | 1 |

### Breakdown of files with 0 cases in the ledger

| Category | Files |
|---|---|
| Only `taggedAs` cases | 14 |
| Declares only `abstract class` or `trait` | 13 |
| Other | 157 |
| Total | 184 |

The files declaring only `abstract class` or `trait` are listed below. They are candidates for `fixture`, but changing node kind requires human approval.

- `cluster-sharding-typed/src/test/scala/docs/org/apache/pekko/cluster/sharding/typed/ShardingCompileOnlySpec.scala`
- `docs/src/test/java/jdocs/persistence/PersistenceMultiDocTest.java`
- `docs/src/test/scala/docs/CompileOnlySpec.scala`
- `docs/src/test/scala/docs/persistence/PersistenceMultiDocSpec.scala`
- `docs/src/test/scala/docs/stream/cookbook/RecipeSpec.scala`
- `persistence-typed-tests/src/test/scala/docs/org/apache/pekko/persistence/typed/ReplicatedEventSourcingCompileOnlySpec.scala`
- `persistence-typed-tests/src/test/scala/docs/org/apache/pekko/persistence/typed/ReplicationBaseSpec.scala`
- `remote-tests/src/test/scala/org/apache/pekko/remote/testkit/STMultiNodeSpec.scala`
- `remote/src/test/scala/org/apache/pekko/remote/NetworkFailureSpec.scala`
- `remote/src/test/scala/org/apache/pekko/remote/artery/ArteryMultiNodeSpec.scala`
- `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamSpec.scala`
- `testkit/src/test/scala/org/apache/pekko/testkit/AbstractSpec.scala`
- `testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala`

## 2. TestKit capabilities

### Occurrences by capability

Files is the count of files matching the regex at least once. "In baseline list" indicates whether the capability appears in the 11-item baseline TestKit list.

| Category | Capability | Regex | Files | Occurrences | In baseline list |
|---|---|---|---|---|---|
| Base fixture | `extends PekkoSpec` | `extends\s+PekkoSpec\b` | 340 | 359 | No |
| Base fixture | `extends StreamSpec` | `extends\s+StreamSpec\b` | 186 | 187 | No |
| Base fixture | `ActorTestKit` family | `\b(ScalaTestWithActorTestKit\|ActorTestKit)\b` | 186 | 431 | No |
| classic | `PekkoSpec` | `\bPekkoSpec\b` | 393 | 779 | No |
| classic | `TestKit` | `\bTestKit(Base)?\b` | 113 | 557 | Yes |
| classic | `testActor` | `\btestActor\b` | 157 | 805 | No |
| classic | `ImplicitSender` | `\bImplicitSender\b` | 171 | 297 | No |
| classic | `DefaultTimeout` | `\bDefaultTimeout\b` | 71 | 126 | No |
| classic | `expectMsg*` | `\bexpectMsg\w*\b` | 310 | 3,235 | Yes |
| classic | `expectNoMessage` | `\bexpectNoMessage\b` | 249 | 973 | Yes |
| classic | `TestProbe` | `\bTestProbe\b` | 280 | 1,717 | Yes |
| classic | `expectTerminated` | `\bexpectTerminated\b` | 130 | 348 | No |
| classic | `lastSender` | `\blastSender\b` | 29 | 110 | No |
| classic | `EventFilter` | `\b(EventFilter\|filterEvents\|filterException)\b` | 116 | 471 | No |
| classic | `TestLatch` | `\bTestLatch\b` | 43 | 211 | Yes |
| classic | `within` | `\bwithin\(` | 58 | 182 | Yes |
| classic | `awaitAssert` | `\bawaitAssert\b` | 86 | 278 | No |
| classic | `awaitCond` | `\bawaitCond\b` | 39 | 124 | No |
| classic | `fishForMessage` | `\bfishForMessage\b` | 18 | 34 | No |
| classic | `receiveWhile` | `\breceiveWhile\b` | 16 | 23 | No |
| classic | `receiveN` | `\breceiveN\b` | 33 | 82 | No |
| classic | `receiveOne` | `\breceiveOne\b` | 4 | 4 | No |
| classic | `ignoreMsg` | `\bignoreMsg\b` | 6 | 9 | No |
| classic | `TestActorRef` | `\bTestActorRef\b` | 9 | 87 | Yes |
| classic | `TestFSMRef` | `\bTestFSMRef\b` | 3 | 16 | No |
| classic | `CallingThreadDispatcher` | `\bCallingThreadDispatcher\b` | 7 | 16 | No |
| classic | `TestBarrier` | `\bTestBarrier\b` | 1 | 1 | Yes |
| classic | `setAutoPilot` | `\bsetAutoPilot\b` | 3 | 3 | No |
| typed | `expectMessage` family (typed) | `\bexpectMessage(Type\|Class)?\b` | 155 | 1,745 | No |
| typed | `receiveMessage` family (typed) | `\breceiveMessages?\b` | 131 | 736 | No |
| typed | `BehaviorTestKit` | `\bBehaviorTestKit\b` | 11 | 127 | No |
| typed | `TestInbox` | `\bTestInbox\b` | 17 | 116 | No |
| typed | `LoggingTestKit` family | `\b(LoggingTestKit\|LoggingEventFilter)\b` | 40 | 276 | No |
| typed | `LogCapturing` | `\bLogCapturing\b` | 212 | 435 | No |
| typed | `ManualTime` | `\bManualTime\b` | 2 | 8 | No |
| stream | stream testkit (`TestSubscriber`/`TestPublisher`/`TestSink`/`TestSource`) | `\b(TestSubscriber\|TestPublisher\|TestSink\|TestSource)\b` | 194 | 1,996 | No |
| Other | Java serialization (`JavaSerializer`/`ObjectOutputStream`/`ObjectInputStream`) | `\b(JavaSerializer\|ObjectOutputStream\|ObjectInputStream)\b` | 10 | 63 | No |

### File counts by module

Values show the number of files matching each capability at least once.

| Module | Files | `extends PekkoSpec` | `extends StreamSpec` | `ActorTestKit` family | `EventFilter` family | `testActor` | `expectTerminated` | `expectMessage` family | stream testkit |
|---|---|---|---|---|---|---|---|---|---|
| `actor-testkit-typed` | 23 | 0 | 0 | 13 | 0 | 0 | 2 | 15 | 0 |
| `actor-tests` | 177 | 114 | 0 | 0 | 41 | 43 | 25 | 0 | 0 |
| `actor-typed-tests` | 117 | 2 | 0 | 65 | 0 | 1 | 23 | 49 | 0 |
| `cluster` | 38 | 21 | 0 | 0 | 2 | 4 | 2 | 0 | 0 |
| `cluster-metrics` | 9 | 7 | 0 | 0 | 0 | 1 | 0 | 0 | 0 |
| `cluster-sharding` | 36 | 28 | 0 | 0 | 2 | 3 | 8 | 0 | 0 |
| `cluster-sharding-typed` | 35 | 0 | 0 | 15 | 0 | 0 | 1 | 11 | 0 |
| `cluster-tools` | 13 | 9 | 0 | 0 | 0 | 4 | 0 | 0 | 0 |
| `cluster-typed` | 25 | 1 | 0 | 14 | 0 | 0 | 1 | 10 | 0 |
| `coordination` | 3 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| `discovery` | 9 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `distributed-data` | 23 | 3 | 0 | 0 | 0 | 2 | 1 | 0 | 0 |
| `docs` | 173 | 49 | 0 | 11 | 6 | 13 | 12 | 7 | 8 |
| `osgi` | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `persistence` | 42 | 12 | 0 | 0 | 12 | 21 | 12 | 0 | 0 |
| `persistence-query` | 7 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 3 |
| `persistence-shared` | 3 | 3 | 0 | 0 | 0 | 1 | 0 | 0 | 0 |
| `persistence-tck` | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `persistence-testkit` | 25 | 0 | 0 | 10 | 4 | 8 | 7 | 8 | 4 |
| `persistence-typed` | 22 | 0 | 0 | 12 | 0 | 0 | 9 | 10 | 0 |
| `persistence-typed-tests` | 50 | 0 | 0 | 42 | 0 | 0 | 14 | 41 | 0 |
| `pki` | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `remote` | 107 | 62 | 0 | 0 | 24 | 23 | 6 | 0 | 9 |
| `remote-tests` | 5 | 2 | 0 | 0 | 1 | 2 | 0 | 0 | 0 |
| `serialization-jackson` | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `slf4j` | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `stream-testkit` | 4 | 3 | 0 | 0 | 1 | 0 | 0 | 0 | 3 |
| `stream-tests` | 254 | 9 | 186 | 0 | 18 | 25 | 6 | 0 | 164 |
| `stream-tests-tck` | 24 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| `stream-typed` | 7 | 0 | 0 | 4 | 0 | 0 | 0 | 4 | 2 |
| `stream-typed-tests` | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 1 |
| `testkit` | 15 | 7 | 0 | 0 | 3 | 6 | 1 | 0 | 0 |

## 3. Test infrastructure layers

Layers are defined solely by classic TestKit capabilities. A file's layer number is the highest layer among the capabilities it references.

- Layer none: files referencing none of `ActorSystem`, `TestKit`, `TestProbe`, `ActorTestKit`, `StreamSpec`, or related fixtures.
- Layer 1 capabilities: `PekkoSpec`, `TestKit`, `testActor`, `ImplicitSender`, `DefaultTimeout`, `expectMsg*`, `expectNoMessage`, `TestProbe`, `expectTerminated`, `lastSender`.
- Layer 2 capabilities: `EventFilter`, `TestLatch`, `within`, `awaitAssert`, `awaitCond`, `fishForMessage`, `receiveWhile`, `receiveN`, `receiveOne`, `ignoreMsg`.
- Layer 3 capabilities: `TestActorRef`, `TestFSMRef`, `CallingThreadDispatcher`, `TestBarrier`, `setAutoPilot`.

| Scope | Files | Layer none | Layer 1 | Layer 2 | Layer 3 |
|---|---|---|---|---|---|
| `actor-tests` | 177 | 47 (405) | 64 (377) | 58 (484) | 8 (97) |
| `actor-tests` package `actor` | 49 | 4 (37) | 17 (82) | 26 (232) | 2 (13) |
| `actor-tests` package `util` | 32 | 26 (289) | 6 (38) | 0 (0) | 0 (0) |
| `testkit` | 15 | 2 (9) | 6 (12) | 3 (15) | 4 (45) |

Parenthesized numbers are ledger case counts. Excluding `docs`, layer none totals 244 files (1,221 cases).

## 4. Files referencing Java serialization

| File | Occurrences |
|---|---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala` | 11 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/TypedActorSpec.scala` | 10 |
| `actor-tests/src/test/scala/org/apache/pekko/serialization/SerializationSetupSpec.scala` | 5 |
| `actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala` | 14 |
| `actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala` | 5 |
| `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorRefSerializationSpec.scala` | 3 |
| `cluster-metrics/src/test/scala/org/apache/pekko/cluster/metrics/protobuf/NumberInputStreamSpec.scala` | 8 |
| `remote/src/test/scala/org/apache/pekko/remote/serialization/AllowJavaSerializationOffSpec.scala` | 5 |
| `remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowJavaSerializationSpec.scala` | 1 |
| `remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala` | 1 |
