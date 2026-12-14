# Bundle 1: Java DSL tests (34 files, 314 cases) and `scaladsl` mapping (#1945)

English | [日本語](bundle1-javadsl-mapping.ja.md)

- Upstream reference: Apache Pekko `v2.0.0` (`9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Scope: 34 files across `stream-tests/src/test/java` (31 files) and `stream-typed/src/test/java` (3 files), totaling 314 static `@Test` / `@ParameterizedTest` cases (plus 5 compile-only files and 1 abstract base class, `StreamTest.java`). This document does not decide whether to exclude any case.
- Mechanical classification result: **287 cases mapped to `scaladsl` cases**, and **27 cases that do not map cleanly or involve Java-specific types and are candidates to port as Rust type tests**.

## 1.1 Candidates to port as Rust type tests (27 unmapped or Java-specific cases + 5 compile-only files)

Compile-only files (0 `@Test` cases): `FlowLogWithMarkerTest.java`, `SourceRunWithTest.java`, `SourceUnfoldTest.java`, `ActorFlowCompileTest.java`, and `ActorSourceSinkCompileTest.java` (plus the abstract base class `StreamTest.java`).

| # | Java file | Java case | Closest `scaladsl` candidate (reference) | Rust verification angle (concrete test scenario) |
|---:|---|---|---|---|
| 1 | `io/SinkAsJavaSourceTest.java` | `mustBeAbleToUseAsJavaStream` | `scaladsl/SinkAsJavaStreamSpec.scala`: Java Stream Sink must :: work in happy case | Consume `Source::from_iter([1, 2, 3])` via synchronous pull with `Sink::as_iterator` and verify that `collect::<Vec<_>>()` yields `[1, 2, 3]` in a Stage 10 std integration test |
| 2 | `javadsl/FlowTest.java` | `shouldBePossibleToCreateFromFunction` | `scaladsl/FlowSpec.scala`: A Flow must :: be possible to convert to a processor, and should be able to take a Processor | Connect `Flow::from_function(\|x\| x + 1)` to `Source::from_iter(0..=2)` via `.via(...)` and verify that `Sink::seq` returns `[1, 2, 3]` in Stage 4 |
| 3 | `javadsl/FlowTest.java` | `mustAcceptFunctionsOverWiderAndNarrowerTypes` | `scaladsl/FlowCompileSpec.scala`: Flow should :: accept Iterable | Pass trait-bounded and generic functions (such as `impl Fn(&str) -> bool`) to `Flow` operators `filter`, `group_by`, `from_function`, and `fold`, and verify type inference and runtime results in Stages 4 and 7 |
| 4 | `javadsl/JavaFlowSupportCompileTest.java` | `shouldCompile` | `scaladsl/FlowCompileSpec.scala`: Flow should :: not run | No direct Rust equivalent exists for `java.util.concurrent.Flow` (JDK 9+) type conversion tests. Instead, verify that external stream boundary type composition (`Source::from_publisher` and `Sink::as_publisher`) compiles in Stages 1 and 10 |
| 5 | `javadsl/LazyAndFutureFlowTest.java` | `completionStageFlow` | `scaladsl/LazyFlowSpec.scala`: Flow.lazyFlow must :: work in the happy case | Connect `Flow::future_flow` backed by a resolved `Future<Flow>` to `Source::single("one")` and verify that `Sink::seq` returns `["one"]` in Stage 6 |
| 6 | `javadsl/LazyAndFutureSourcesTest.java` | `completionStage` | `scaladsl/SourceSpec.scala`: Source.future must :: work with a successful future | Create `Source::future` from a resolved `Future` (`"one"`) and verify that `Sink::seq` returns `["one"]` in Stage 6 |
| 7 | `javadsl/LazyAndFutureSourcesTest.java` | `completionStageSource` | `scaladsl/SourceSpec.scala`: Source.futureSource must :: work with a successful future | Create `Source::future_source` from a `Future` returning `Source::single("one")`, run with `to_mat(Sink::seq(), Keep::both)`, and verify both inner materialized `Future` completion and output `["one"]` (Stage 6) |
| 8 | `javadsl/LazyAndFutureSourcesTest.java` | `lazyCompletionStage` | `scaladsl/LazySourceSpec.scala`: Source.lazySingle must :: work like a normal source, happy path | Run `Source::lazy_future` whose lazy closure returns a resolved `Future` (`"one"`) into `Sink::seq` and verify output `["one"]` in Stage 6 |
| 9 | `javadsl/LazyAndFutureSourcesTest.java` | `lazyCompletionStageSource` | `scaladsl/LazySourceSpec.scala`: Source.lazySource must :: work in the happy case | Run `Source::lazy_future_source` whose lazy closure returns `Future<Source>` (`"one"`) with `to_mat(Sink::seq(), Keep::both)` and verify both inner materialized `Future` completion and output `["one"]` (Stage 6) |
| 10 | `javadsl/RunnableGraphTest.java` | `beAbleToConvertFromJavaToScala` | `scaladsl/RunnableGraphSpec.scala`: A RunnableGraph must :: allow conversion from scala to java | Rust has a single DSL, so Java-to-Scala conversion is unnecessary. Instead, verify basic materialization where `Source::empty().to(Sink::ignore()).run(&materializer)` returns `NotUsed` in Stage 3 |
| 11 | `javadsl/RunnableGraphTest.java` | `beAbleToConvertFromScalaToJava` | `scaladsl/RunnableGraphSpec.scala`: A RunnableGraph must :: allow conversion from scala to java | Rust has a single DSL, so Scala-to-Java conversion is unnecessary. Instead, verify basic materialization where `RunnableGraph::run(&system)` via `ActorSystem` returns `NotUsed` in Stage 3 |
| 12 | `javadsl/SinkTest.java` | `mustBeAbleToUseCollector` | `scaladsl/StreamConvertersSpec.scala`: Java collector Sink must :: work in the happy case | Run `Source::from_iter([1, 2, 3])` into `Sink::collect::<Vec<_>>()` (`FromIterator` aggregation) and verify output `[1, 2, 3]` in Stage 10 |
| 13 | `javadsl/SinkTest.java` | `mustBeAbleToConvertToJavaInJava` | `scaladsl/SinkSpec.scala`: A Sink must :: be cancellable | Rust has a single DSL, so `Sink::asJava` conversion is unnecessary. Instead, verify that `Sink::cancelled()` constructs and type-checks in Stage 4 |
| 14 | `javadsl/SinkTest.java` | `mustAcceptFunctionsOverWiderAndNarrowerTypes` | `scaladsl/SinkSpec.scala`: A Sink must :: support contramap | Feed `["a", "bb", "ccc"]` into `Sink::fold(0, sum).contramap(\|s: String\| s.len())` and verify that the total is `6` in Stage 4 |
| 15 | `javadsl/SourceTest.java` | `mustBeAbleToUseCallableInput` | `scaladsl/SourceSpec.scala`: Iterator Source must :: properly iterate | Run `Source::from_iterator` with closure `\|\| [4, 3, 2, 1, 0].into_iter()` via `run_foreach` and verify that `4, 3, 2, 1, 0` arrive in order in Stage 4 |
| 16 | `javadsl/SourceTest.java` | `mustCompileMethodsWithJavaDuration` | `scaladsl/TickSourceSpec.scala`: A Flow based on tick publisher must :: produce ticks | Verify that `Source::tick(Duration::from_secs(1), Duration::from_millis(500), ())` accepting `core::time::Duration` compiles and constructs in Stage 6 |
| 17 | `javadsl/SourceTest.java` | `mustBeAbleToConvertToJavaInJava` | `scaladsl/SourceSpec.scala`: Empty Source must :: complete immediately | Rust has a single DSL, so `Source::asJava` conversion is unnecessary. Instead, verify that `Source::empty::<i32>()` constructs and type-checks in Stage 4 |
| 18 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorCompleteWithPredicate` | `scaladsl/SourceSpec.scala`: Empty Source must :: complete immediately | Apply predicate-based `on_error_complete(\|e\| e.message().contains("Boom"))` to a `Source` over `[1, 2]` that fails on element `2`, and verify that `TestSink` receives `1` and completes normally in Stage 4 |
| 19 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorContinueWithPredicate` | `scaladsl/FlowFilterSpec.scala`: A Filter must :: continue if error | Apply predicate-and-handler `on_error_continue` to a `Source` over `[1, 2]` that fails on element `2`, and verify that the handler runs and `TestSink` receives `1` and completes normally in Stage 4 |
| 20 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorResumeWithPredicate` | `scaladsl/FailedSourceSpec.scala`: The Failed Source must :: emit error immediately | Apply predicate-based `on_error_resume(..., \|_\| Source::single(0))` to a `Source` over `[1, 2]` that fails on element `2`, and verify that `TestSink` receives `1`, then `0`, and completes in Stage 4 |
| 21 | `javadsl/SourceTest.java` | `mustAcceptFunctionsOverWiderAndNarrowerTypes` | `scaladsl/SourceSpec.scala`: Iterator Source must :: properly iterate | Chain generic `filter`, `map`, and `fold` functions on `Source::from_iter([-1, 1, 22, 333])` and verify that `Sink::head` returns `6` in Stage 4 |
| 22 | `javadsl/SourceTest.java` | `mustAcceptAsyncFunctionsReturningCompletionStagesOfSubtypes` | `scaladsl/FlowMapAsyncSpec.scala`: A Flow with mapAsync must :: work in the happy case | Chain `map_async(2, \|i\| async move { i * 2 })` and `fold_async(0, \|acc, n\| async move { acc + n })` on `Source::from_iter([1, 2, 3])` and verify that `Sink::head` returns `12` in Stage 6 |
| 23 | `javadsl/SourceTest.java` | `mustAcceptFunctionsReturningOptionalsAndIterablesOfSubtypes` | `scaladsl/SourceSpec.scala`: Source mapOption must :: map and filter elements | Chain `map_option` returning `Option` (even numbers only) and `map_concat` returning `Vec` / `IntoIterator` (duplicating each element twice) on `Source::from_iter([1, 2, 3, 4])`, and verify that `Sink::seq` returns `[2, 2, 4, 4]` in Stage 4 |
| 24 | `javadsl/SourceWithContextTest.java` | `mustConnectPairTypedOutletToJavaSinkInGraphDsl` | `scaladsl/SourceWithContextSpec.scala`: A SourceWithContext must :: add only the requested operators to the Java DSL graph | Connect a `SourceWithContext` (emitting element-context tuples `(i32, String)` with materialized value `"upstream-control"`) to `Sink::seq` inside `GraphDSL` with `Keep::both`, and verify both the materialized value and `[(30, "request-3"), (50, "request-5")]` in Stage 6 |
| 25 | `stage/StageTest.java` | `javaStageUsage` | `scaladsl/GraphStageSpec.scala`: A GraphStage must :: work in the happy case | Chain a user-defined custom `GraphStage` (identity stage) twice via `.via(identity).via(identity)` and verify that `[0, 1, 2, 3, 4, 5]` passes through unchanged in Stage 2 |
| 26 | `typed/javadsl/CustomGuardianAndMaterializerTest.java` | `useSystemWideMaterialiser` | `typed/scaladsl/MaterializerForTypedSpec.scala`: Materialization in typed should :: use system materializer by default | Pass a typed `ActorSystem` directly to `Source::single("hello").run_with(Sink::head(), &typed_system)` and verify that `"hello"` is returned via the default system-wide `Materializer` in Stage 12 |
| 27 | `typed/javadsl/CustomGuardianAndMaterializerTest.java` | `createCustomSystemLevelMaterialiser` | `typed/scaladsl/MaterializerForTypedSpec.scala`: Materialization in typed should :: use system materializer by default | Create a custom system-level `Materializer` from a typed `ActorSystem` via `Materializer::create(&typed_system)` and verify that `Source::single("hello").run_with(Sink::head(), &materializer)` returns `"hello"` in Stage 12 |

## 1.2 One-to-one mapping to `scaladsl` cases (287 cases)

Paths are relative to `org/apache/pekko/stream/`.

| # | Java file | Java case | Corresponding `scaladsl` file | Corresponding `scaladsl` case |
|---:|---|---|---|---|
| 1 | `StreamAttributeDocTest.java` | `runnableAttributesExample` | `StreamAttributeDocSpec.scala` | Setting attributes on the runnable stream must :: be shown |
| 2 | `io/InputStreamSinkTest.java` | `mustReadEventViaInputStream` | `io/InputStreamSinkSpec.scala` | InputStreamSink must :: read bytes from InputStream |
| 3 | `io/OutputStreamSinkTest.java` | `mustSignalFailureViaFailingFuture` | `scaladsl/FlowFoldAsyncSpec.scala` | A FoldAsync must :: signal future failure |
| 4 | `io/OutputStreamSourceTest.java` | `mustSendEventsViaOutputStream` | `io/OutputStreamSourceSpec.scala` | OutputStreamSource must :: read bytes from OutputStream |
| 5 | `javadsl/AttributesTest.java` | `mustGetAttributesByClass` | `scaladsl/AttributesSpec.scala` | the default dispatcher attributes must :: use the default-io-dispatcher by default |
| 6 | `javadsl/AttributesTest.java` | `mustGetAttributeByClass` | `scaladsl/AttributesSpec.scala` | the default dispatcher attributes must :: use the default-io-dispatcher by default |
| 7 | `javadsl/AttributesTest.java` | `mustGetMissingAttributeByClass` | `scaladsl/AttributesSpec.scala` | the default dispatcher attributes must :: use the default-io-dispatcher by default |
| 8 | `javadsl/AttributesTest.java` | `mustGetPossiblyMissingAttributeByClass` | `scaladsl/AttributesSpec.scala` | the default dispatcher attributes must :: use the default-io-dispatcher by default |
| 9 | `javadsl/AttributesTest.java` | `mustGetPossiblyMissingFirstAttributeByClass` | `scaladsl/AttributesSpec.scala` | the default dispatcher attributes must :: use the default-io-dispatcher by default |
| 10 | `javadsl/AttributesTest.java` | `mustGetMissingFirstAttributeByClass` | `scaladsl/AttributesSpec.scala` | the default dispatcher attributes must :: use the default-io-dispatcher by default |
| 11 | `javadsl/FlowTest.java` | `mustBeAbleToUseSimpleOperators` | `scaladsl/FlowConflateSpec.scala` | Conflate must :: work on a variable rate chain (simple conflate) |
| 12 | `javadsl/FlowTest.java` | `mustBeAbleToUseDoOnFirst` | `scaladsl/FlowDoOnFirstSpec.scala` | A DoOnFirst must :: can only invoke on first |
| 13 | `javadsl/FlowTest.java` | `mustBeAbleToUseDoOnCancel` | `scaladsl/FlowDoOnCancelSpec.scala` | A DoOnCancel must :: be invoked once on normal cancellation |
| 14 | `javadsl/FlowTest.java` | `mustBeAbleToUseDoOnFirstOnEmptySource` | `scaladsl/FlowCollectFirstSpec.scala` | A CollectFirst must :: complete with empty Source |
| 15 | `javadsl/FlowTest.java` | `mustBeAbleToUseGroupedAdjacentBy` | `scaladsl/FlowGroupedAdjacentByWeightedSpec.scala` | A GroupedAdjacentByWeighted must :: group adjacent elements by predicate |
| 16 | `javadsl/FlowTest.java` | `mustBeAbleToUseGroupedAdjacentByWeighted` | `scaladsl/FlowGroupedAdjacentByWeightedSpec.scala` | A GroupedAdjacentByWeighted must :: group adjacent elements by predicate |
| 17 | `javadsl/FlowTest.java` | `mustBeAbleToUseContraMap` | `scaladsl/FlowMapSpec.scala` | A Map must :: map |
| 18 | `javadsl/FlowTest.java` | `mustBeAbleToUseDiMap` | `scaladsl/FlowMapSpec.scala` | A Map must :: map |
| 19 | `javadsl/FlowTest.java` | `mustBeAbleToUseDropWhile` | `scaladsl/FlowDropWhileSpec.scala` | A DropWhile must :: continue if error |
| 20 | `javadsl/FlowTest.java` | `mustBeAbleToUseStatefulMaponcat` | `scaladsl/FlowStatefulMapSpec.scala` | A StatefulMap must :: be able to resume |
| 21 | `javadsl/FlowTest.java` | `mustBeAbleToUseStatefulMap` | `scaladsl/FlowStatefulMapSpec.scala` | A StatefulMap must :: be able to resume |
| 22 | `javadsl/FlowTest.java` | `mustBeAbleToUseMapWithResource` | `scaladsl/FlowMapSpec.scala` | A Map must :: map |
| 23 | `javadsl/FlowTest.java` | `mustBeAbleToUseMapWithAutoCloseableResource` | `scaladsl/FlowMapWithResourceSpec.scala` | MapWithResource must :: continue with autoCloseable when Strategy is Resume and exception happened |
| 24 | `javadsl/FlowTest.java` | `mustBeAbleToUseFoldWhile` | `scaladsl/FlowFoldWhileSpec.scala` | A Fold While must :: can be used in the happy path |
| 25 | `javadsl/FlowTest.java` | `mustBeAbleToUseIntersperse` | `scaladsl/FlowIntersperseSpec.scala` | A Intersperse must :: surround empty stream with [] |
| 26 | `javadsl/FlowTest.java` | `mustBeAbleToUseIntersperseAndConcat` | `scaladsl/FlowConcatSpec.scala` | concat must :: work in example |
| 27 | `javadsl/FlowTest.java` | `mustBeAbleToUseTakeWhile` | `scaladsl/FlowTakeWhileSpec.scala` | A TakeWhile must :: continue if error |
| 28 | `javadsl/FlowTest.java` | `mustBeAbleToUseVia` | `scaladsl/FlowDispatcherSpec.scala` | Flow with dispatcher setting must :: use the default dispatcher |
| 29 | `javadsl/FlowTest.java` | `mustBeAbleToUseGroupBy` | `scaladsl/FlowGroupBySpec.scala` | groupBy must :: work in the happy case |
| 30 | `javadsl/FlowTest.java` | `mustBeAbleToUseSplitWhen` | `scaladsl/FlowSplitWhenSpec.scala` | splitWhen must :: work in the happy case |
| 31 | `javadsl/FlowTest.java` | `mustBeAbleToUseSplitAfter` | `scaladsl/FlowSplitAfterSpec.scala` | splitAfter must :: work in the happy case |
| 32 | `javadsl/FlowTest.java` | `mustBeAbleToUseMerge` | `scaladsl/FlowFlattenMergeSpec.scala` | A FattenMerge must :: work in the nominal case |
| 33 | `javadsl/FlowTest.java` | `mustBeAbleToUsefromSourceCompletionStage` | `scaladsl/CoupledTerminationFlowSpec.scala` | Completion must :: cancel in:Sink => cancel out:Source |
| 34 | `javadsl/FlowTest.java` | `mustBeAbleToUseZip` | `scaladsl/FlowZipSpec.scala` | A Zip for Flow must :: work in the happy case |
| 35 | `javadsl/FlowTest.java` | `mustBeAbleToUseZipAll` | `scaladsl/FlowZipAllSpec.scala` | A zipAll for Flow must :: work for equal lengths |
| 36 | `javadsl/FlowTest.java` | `mustBeAbleToUseConcat` | `scaladsl/FlowConcatSpec.scala` | concat must :: work in example |
| 37 | `javadsl/FlowTest.java` | `mustBeAbleToUsePrepend` | `scaladsl/FlowConcatSpec.scala` | be able to prepend a Source to a Flow |
| 38 | `javadsl/FlowTest.java` | `mustBeAbleToUsePrefixAndTail` | `scaladsl/FlowPrefixAndTailSpec.scala` | PrefixAndTail must :: work on empty input |
| 39 | `javadsl/FlowTest.java` | `mustBeAbleToUseConcatAllWithSources` | `scaladsl/FlowConcatAllLazySpec.scala` | ConcatAllLazy must :: lazy materialization other sources |
| 40 | `javadsl/FlowTest.java` | `mustBeAbleToUseFlatMapMerge` | `scaladsl/FlowFlattenMergeSpec.scala` | A FattenMerge must :: propagate failure from map function |
| 41 | `javadsl/FlowTest.java` | `mustBeAbleToUseSwitchMap` | `scaladsl/FlowMapSpec.scala` | A Map must :: map |
| 42 | `javadsl/FlowTest.java` | `mustBeAbleToUseBuffer` | `scaladsl/FlowBatchSpec.scala` | Batch must :: work with a buffer and fold |
| 43 | `javadsl/FlowTest.java` | `mustBeAbleToUseWatchTermination` | `scaladsl/FlowWatchTerminationSpec.scala` | A WatchTermination must :: complete future for graph |
| 44 | `javadsl/FlowTest.java` | `mustBeAbleToUseConflate` | `scaladsl/FlowConflateSpec.scala` | Conflate must :: work with a buffer and fold |
| 45 | `javadsl/FlowTest.java` | `mustBeAbleToUseBatch` | `scaladsl/FlowBatchSpec.scala` | Batch must :: work with a buffer and fold |
| 46 | `javadsl/FlowTest.java` | `mustBeAbleToUseBatchWeighted` | `scaladsl/FlowBatchWeightedSpec.scala` | BatchWeighted must :: Not aggregate heavy elements |
| 47 | `javadsl/FlowTest.java` | `mustBeAbleToUseExpand` | `scaladsl/FlowExpandSpec.scala` | Expand must :: work on a variable rate chain |
| 48 | `javadsl/FlowTest.java` | `mustBeAbleToUseMapAsync` | `scaladsl/FlowMapAsyncSpec.scala` | A Flow with mapAsync must :: signal error from mapAsync |
| 49 | `javadsl/FlowTest.java` | `mustBeAbleToUseMapAsyncForFutureWithNullResult` | `scaladsl/FlowMapAsyncSpec.scala` | A Flow with mapAsync must :: complete stage if future with null result is completed last |
| 50 | `javadsl/FlowTest.java` | `mustBeAbleToUseMapAsyncPartitioned` | `scaladsl/FlowMapAsyncPartitionedSpec.scala` | A Flow with mapAsyncPartitioned must :: produce future elements |
| 51 | `javadsl/FlowTest.java` | `mustBeAbleToUseMapAsyncPartitionedUnordered` | `scaladsl/FlowMapAsyncUnorderedSpec.scala` | A Flow with mapAsyncUnordered must :: signal error from mapAsyncUnordered |
| 52 | `javadsl/FlowTest.java` | `mustBeAbleToUseCollect` | `scaladsl/FlowCollectSpec.scala` | A Collect must :: collect |
| 53 | `javadsl/FlowTest.java` | `mustBeAbleToUseCollectWhile` | `scaladsl/FlowCollectWhileSpec.scala` | A CollectWhile must :: collect in happy path |
| 54 | `javadsl/FlowTest.java` | `mustBeAbleToUseCollectFirst` | `scaladsl/FlowCollectFirstSpec.scala` | A CollectFirst must :: collect in happy path |
| 55 | `javadsl/FlowTest.java` | `mustBeAbleToUseCollectType` | `scaladsl/FlowCollectTypeSpec.scala` | A CollectType must :: collectType with references |
| 56 | `javadsl/FlowTest.java` | `mustBeAbleToRecover` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow |
| 57 | `javadsl/FlowTest.java` | `mustBeAbleToRecoverClass` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow |
| 58 | `javadsl/FlowTest.java` | `mustBeAbleToRecoverWithSource` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover with empty source |
| 59 | `javadsl/FlowTest.java` | `mustBeAbleToRecoverWithClass` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow |
| 60 | `javadsl/FlowTest.java` | `mustBeAbleToRecoverWithRetries` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow with failed source retries |
| 61 | `javadsl/FlowTest.java` | `mustBeAbleToRecoverWithRetriesClass` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow with failed source retries |
| 62 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorComplete` | `scaladsl/FlowOnCompleteSpec.scala` | A Flow with onComplete must :: yield the first error |
| 63 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorContinue` | `scaladsl/FlowFilterSpec.scala` | A Filter must :: continue if error |
| 64 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorResume` | `scaladsl/FlowFilterSpec.scala` | A Filter must :: continue if error |
| 65 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorCompleteWithDedicatedException` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 66 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorContinueWithDedicatedException` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 67 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorResumeWithDedicatedException` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 68 | `javadsl/FlowTest.java` | `mustBeAbleToFailWhenExceptionTypeNotMatch` | `scaladsl/FlowOnErrorCompleteSpec.scala` | A CompleteOn must :: can complete with dedicated exception type |
| 69 | `javadsl/FlowTest.java` | `mustBeAbleToFailWhenOnErrorContinueExceptionTypeNotMatch` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 70 | `javadsl/FlowTest.java` | `onErrorResumeMustBeAbleToFailWhenExceptionTypeNotMatch` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 71 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorCompleteWithPredicate` | `scaladsl/FlowOnCompleteSpec.scala` | A Flow with onComplete must :: yield the first error |
| 72 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorContinueWithPredicate` | `scaladsl/FlowFilterSpec.scala` | A Filter must :: continue if error |
| 73 | `javadsl/FlowTest.java` | `mustBeAbleToOnErrorResumeWithPredicate` | `scaladsl/FlowFilterSpec.scala` | A Filter must :: continue if error |
| 74 | `javadsl/FlowTest.java` | `mustBeAbleToMapErrorClass` | `scaladsl/FlowMapAsyncSpec.scala` | A Flow with mapAsync must :: signal error from mapAsync |
| 75 | `javadsl/FlowTest.java` | `mustBeAbleToMapErrorClassExactly` | `scaladsl/FlowMapAsyncSpec.scala` | A Flow with mapAsync must :: signal error from mapAsync |
| 76 | `javadsl/FlowTest.java` | `mustBeAbleToMapErrorSuperClass` | `scaladsl/FlowMapAsyncSpec.scala` | A Flow with mapAsync must :: signal error from mapAsync |
| 77 | `javadsl/FlowTest.java` | `mustBeAbleToMaterializeIdentityWithJavaFlow` | `scaladsl/FlowSpec.scala` | A Flow must :: eliminate itself if identity |
| 78 | `javadsl/FlowTest.java` | `mustBeAbleToMaterializeIdentityToJavaSink` | `scaladsl/FlowAppendSpec.scala` | Flow should :: append Sink |
| 79 | `javadsl/FlowTest.java` | `mustBeAbleToBroadcastEagerCancel` | `scaladsl/FlowIteratorSpec.scala` | not produce after cancel |
| 80 | `javadsl/FlowTest.java` | `mustBeAbleToUseZipWith` | `scaladsl/FlowZipSpec.scala` | A Zip for Flow must :: work in the happy case |
| 81 | `javadsl/FlowTest.java` | `mustBeAbleToUseZip2` | `scaladsl/FlowZipSpec.scala` | A Zip for Flow must :: work in the happy case |
| 82 | `javadsl/FlowTest.java` | `mustBeAbleToUseMerge2` | `scaladsl/FlowMergeSpec.scala` | A Merge for Flow  must :: work in the happy case |
| 83 | `javadsl/FlowTest.java` | `mustBeAbleToUseInitialTimeout` | `impl/TimeoutsSpec.scala` | InitialTimeout must :: fail if no initial element passes until timeout |
| 84 | `javadsl/FlowTest.java` | `mustBeAbleToUseCompletionTimeout` | `impl/TimeoutsSpec.scala` | CompletionTimeout must :: fail if not completed until timeout |
| 85 | `javadsl/FlowTest.java` | `mustBeAbleToUseIdleTimeout` | `impl/TimeoutsSpec.scala` | IdleTimeout must :: fail if time between elements is too large |
| 86 | `javadsl/FlowTest.java` | `mustBeAbleToUseKeepAlive` | `scaladsl/FlowIdleInjectSpec.scala` | keepAlive must :: immediately pull upstream |
| 87 | `javadsl/FlowTest.java` | `mustSuitablyOverrideAttributeHandlingMethods` | `scaladsl/BidiFlowSpec.scala` | A BidiFlow must :: suitably override attribute handling methods |
| 88 | `javadsl/FlowTest.java` | `mustBeAbleToUseAlsoTo` | `scaladsl/FlowDispatcherSpec.scala` | Flow with dispatcher setting must :: use the default dispatcher |
| 89 | `javadsl/FlowTest.java` | `mustBeAbleToUseAlsoToWithPropagateCancellation` | `scaladsl/FlowAlsoToSpec.scala` | alsoTo with propagateCancellation=false must :: complete normally when upstream completes |
| 90 | `javadsl/FlowTest.java` | `mustBeAbleToUseAlsoToAll` | `scaladsl/FlowAlsoToAllSpec.scala` | An also to all must :: publish elements to all its downstream |
| 91 | `javadsl/FlowTest.java` | `mustBeAbleToUseDivertTo` | `scaladsl/FlowDispatcherSpec.scala` | Flow with dispatcher setting must :: use the default dispatcher |
| 92 | `javadsl/FlowTest.java` | `mustBeAbleToUseMaterializeIntoSource` | `scaladsl/FlowSpec.scala` | Flow pre-materialization must :: materialize into source |
| 93 | `javadsl/FlowTest.java` | `mustBeAbleToUseLazyInit` | `scaladsl/FlowConcatSpec.scala` | concatLazy must :: work in example |
| 94 | `javadsl/FlowTest.java` | `mustBeAbleToConvertToJavaInJava` | `scaladsl/FlowSpec.scala` | A Flow must :: be possible to convert to a processor, and should be able to take a Processor |
| 95 | `javadsl/FlowTest.java` | `useFlatMapPrefix` | `scaladsl/FlowFlatMapPrefixSpec.scala` | attributes propagation must :: propagate attribute applied to flatMapPrefix |
| 96 | `javadsl/FlowTest.java` | `useFlatMapPrefixSubSource` | `scaladsl/FlowFlatMapPrefixSpec.scala` | attributes propagation must :: propagate attribute applied to flatMapPrefix |
| 97 | `javadsl/FlowTest.java` | `mustAcceptConcreteIterableFunctionsInMapConcatAndStatefulMapConcat` | `scaladsl/FlowStatefulMapConcatSpec.scala` | A StatefulMapConcat must :: be able to restart |
| 98 | `javadsl/FlowTest.java` | `flowRecoverWithRetriesMustAcceptConcreteSourcePartialFunction` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow with failed source retries |
| 99 | `javadsl/FlowTest.java` | `subFlowRecoverWithMustAcceptConcreteSourcePartialFunction` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow with failed source retries |
| 100 | `javadsl/FlowTest.java` | `subFlowRecoverWithRetriesMustAcceptConcreteSourcePartialFunction` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow with failed source retries |
| 101 | `javadsl/FlowTest.java` | `mustAcceptNonListIterablesOfSourcesInFlowAndSubFlow` | `scaladsl/FlowCompileSpec.scala` | Flow should :: accept Iterable |
| 102 | `javadsl/FlowTest.java` | `mustAcceptAnyFlowGraphInFlowFactories` | `scaladsl/FlowCompileSpec.scala` | Flow should :: accept Iterable |
| 103 | `javadsl/FlowTest.java` | `flowRecoverWithMustAcceptConcreteSourceCreator` | `scaladsl/FlowRecoverWithSpec.scala` | A RecoverWith must :: recover on a Flow with failed source retries |
| 104 | `javadsl/FlowTest.java` | `zipWithIndex` | `scaladsl/FlowZipWithIndexSpec.scala` | A ZipWithIndex for Flow  must :: work in the happy case |
| 105 | `javadsl/FlowTest.java` | `zipWithIndexInSubFlow` | `scaladsl/FlowZipWithIndexSpec.scala` | A ZipWithIndex for Flow  must :: work in the happy case |
| 106 | `javadsl/FlowTest.java` | `mustAcceptFlowsEmittingASubtypeOfTheResultingElementType` | `scaladsl/FlowMapAsyncSpec.scala` | A Flow with mapAsync must :: complete without emitting any element after a sequence of nulls only |
| 107 | `javadsl/FlowThrottleTest.java` | `mustWorksForTwoStreams` | `scaladsl/FlowThrottleSpec.scala` | Throttle for single cost elements must :: work if there are two throttles in different streams |
| 108 | `javadsl/FlowUnfoldAsyncTest.java` | `testFoldAsync` | `scaladsl/FlowFoldAsyncSpec.scala` | A FoldAsync must :: work when using Source.foldAsync |
| 109 | `javadsl/FlowWithContextTest.java` | `simpleCaseHappyPath` | `scaladsl/FlowWithContextThrottleSpec.scala` | throttle() on FlowWithContextOps must :: on FlowWithContext must :: work for the happy case |
| 110 | `javadsl/FlowWithContextTest.java` | `mustAllowComposingFlows` | `scaladsl/FlowWithContextLogSpec.scala` | log() from FlowWithContextOps must :: on FlowWithContext must :: allow extracting value to be logged |
| 111 | `javadsl/FlowWithContextTest.java` | `mustPassContextThroughAdditionalFilteringOperators` | `scaladsl/FlowWithContextSpec.scala` | A FlowWithContext must :: pass through contexts using additional filtering operators |
| 112 | `javadsl/FlowWithContextTest.java` | `mustPassContextThroughTruncatingOperators` | `scaladsl/FlowWithContextSpec.scala` | A FlowWithContext must :: pass through contexts using truncating operators |
| 113 | `javadsl/FlowWithContextThrottleTest.java` | `mustWorksForTwoStreams` | `scaladsl/FlowThrottleSpec.scala` | Throttle for single cost elements must :: work if there are two throttles in different streams |
| 114 | `javadsl/FramingTest.java` | `mustBeAbleToUseFraming` | `scaladsl/FramingSpec.scala` | Delimiter bytes based framing must :: work with empty streams |
| 115 | `javadsl/GraphDslTest.java` | `demonstrateBuildSimpleGraph` | `scaladsl/GraphDSLCompileSpec.scala` | A Graph should :: build simple merge |
| 116 | `javadsl/GraphDslTest.java` | `mustKeepFlowingWhenNonEagerBroadcastOutputCancels` | `scaladsl/GraphBroadcastSpec.scala` | A broadcast must :: continue to remaining outputs when a non-eager output cancels |
| 117 | `javadsl/GraphDslTest.java` | `demonstrateConnectErrors` | `scaladsl/GraphConcatSpec.scala` | Concat must :: correctly handle async errors in secondary upstream |
| 118 | `javadsl/GraphDslTest.java` | `demonstrateReusingFlowInGraph` | `scaladsl/GraphOpsIntegrationSpec.scala` | GraphDSLs must :: be able to run plain flow |
| 119 | `javadsl/GraphDslTest.java` | `demonstrateMatValue` | `scaladsl/GraphDSLCompileSpec.scala` | A Graph should :: support mapMaterializedValue |
| 120 | `javadsl/GraphDslTest.java` | `beAbleToUseMergeSortedWithGraphDSL` | `impl/fusing/GraphInterpreterSpec.scala` | GraphInterpreter must :: implement merge |
| 121 | `javadsl/GraphDslTest.java` | `beAbleToUseOrElseWithGraphDSL` | `scaladsl/GraphOpsIntegrationSpec.scala` | GraphDSLs must :: be possible to use with generated components |
| 122 | `javadsl/GraphDslTest.java` | `beAbleToUseWireTapWithGraphDSL` | `scaladsl/GraphWireTapSpec.scala` | A wire tap must :: wireTap must broadcast to the tap |
| 123 | `javadsl/GraphDslTest.java` | `beAbleToUseInterleaveWithGraphDSL` | `scaladsl/GraphOpsIntegrationSpec.scala` | GraphDSLs must :: be possible to use with generated components |
| 124 | `javadsl/GraphDslTest.java` | `beAbleToConstructClosedGraphFromList` | `scaladsl/GraphDSLCompileSpec.scala` | A Graph should :: detect cycle in  |
| 125 | `javadsl/GraphDslTest.java` | `canUseMapMaterializedValueOnGraphs` | `scaladsl/GraphDSLCompileSpec.scala` | A Graph should :: support mapMaterializedValue |
| 126 | `javadsl/JsonFramingTest.java` | `mustBeAbleToParseJsonArray` | `scaladsl/JsonFramingSpec.scala` | collecting multiple json should :: parse json array |
| 127 | `javadsl/KillSwitchTest.java` | `beAbleToUseKillSwitch` | `scaladsl/FlowKillSwitchSpec.scala` | A UniqueKillSwitch must :: stop a stream if requested |
| 128 | `javadsl/KillSwitchTest.java` | `beAbleToUseKillSwitchAbort` | `scaladsl/FlowKillSwitchSpec.scala` | A UniqueKillSwitch must :: stop a stream if requested |
| 129 | `javadsl/KillSwitchTest.java` | `beAbleToUseSingleKillSwitch` | `scaladsl/FlowKillSwitchSpec.scala` | A UniqueKillSwitch must :: stop a stream if requested |
| 130 | `javadsl/LazyAndFutureFlowTest.java` | `lazyFlow` | `scaladsl/LazyFlowSpec.scala` | Flow.lazyFlow must :: work in the happy case |
| 131 | `javadsl/LazyAndFutureFlowTest.java` | `lazyCompletionStageFlow` | `scaladsl/LazyFlowSpec.scala` | Flow.lazyFlow must :: work in the happy case |
| 132 | `javadsl/LazyAndFutureSourcesTest.java` | `lazySingle` | `scaladsl/LazySourceSpec.scala` | Source.lazySingle must :: work like a normal source, happy path |
| 133 | `javadsl/LazyAndFutureSourcesTest.java` | `lazySource` | `scaladsl/LazySourceSpec.scala` | Source.lazySource must :: fail when lazy source is failed |
| 134 | `javadsl/RetryFlowTest.java` | `withBackoffShouldRetry` | `scaladsl/RetryFlowSpec.scala` | RetryFlow.withBackoff should :: send elements through |
| 135 | `javadsl/RetryFlowTest.java` | `withBackoffAndContextShouldRetry` | `scaladsl/RetryFlowSpec.scala` | RetryFlow.withBackoffAndContext should :: work with a buffer in the inner flow |
| 136 | `javadsl/RetryFlowTest.java` | `retryFailedResponses` | `scaladsl/RetryFlowSpec.scala` | Coordinator should :: retry for a failure |
| 137 | `javadsl/RetryFlowTest.java` | `supportFlowWithContext` | `scaladsl/RetryFlowSpec.scala` | RetryFlow.withBackoffAndContext should :: work with a buffer in the inner flow |
| 138 | `javadsl/SetupTest.java` | `shouldExposeMaterializerAndAttributesToSource` | `scaladsl/FromMaterializationSpec.scala` | Source.fromMaterializer should :: expose attributes |
| 139 | `javadsl/SetupTest.java` | `shouldExposeMaterializerAndAttributesToFlow` | `scaladsl/FromMaterializationSpec.scala` | Flow.fromMaterializer should :: expose attributes |
| 140 | `javadsl/SetupTest.java` | `shouldExposeMaterializerAndAttributesToSink` | `scaladsl/FromMaterializationSpec.scala` | Sink.fromMaterializer should :: expose attributes |
| 141 | `javadsl/SinkTest.java` | `mustBeAbleToUseFanoutPublisher` | `scaladsl/PublisherSinkSpec.scala` | A PublisherSink must :: be able to use Publisher in materialized value transformation |
| 142 | `javadsl/SinkTest.java` | `mustBeAbleToUseFuture` | `scaladsl/SinkForeachAsyncSpec.scala` | resume after failed future |
| 143 | `javadsl/SinkTest.java` | `mustBeAbleToUseFold` | `scaladsl/EagerFutureSinkSpec.scala` | Sink.eagerFutureSink must :: work with Sink.fold on an empty stream |
| 144 | `javadsl/SinkTest.java` | `mustBeAbleToUseFoldWhile` | `scaladsl/SinkFoldSpec.scala` | sink.foldWhile must :: works in happy path |
| 145 | `javadsl/SinkTest.java` | `mustBeAbleToUseActorRefSink` | `scaladsl/ActorRefSinkSpec.scala` | A ActorRefSink must :: send the elements to the ActorRef |
| 146 | `javadsl/SinkTest.java` | `mustBeAbleToUseCollectorOnSink` | `scaladsl/PublisherSinkSpec.scala` | A PublisherSink must :: be able to use Publisher in materialized value transformation |
| 147 | `javadsl/SinkTest.java` | `mustAcceptConcreteFanOutStrategyInCombine` | `scaladsl/SinkSpec.scala` | A Sink must :: combine single sink with Partition should route through strategy (not type-preserving) |
| 148 | `javadsl/SinkTest.java` | `mustAcceptNonListIterablesOfSinks` | `typed/scaladsl/ActorSourceSinkSpec.scala` | ActorSink should :: accept messages |
| 149 | `javadsl/SinkTest.java` | `mustAcceptAnySinkGraphInSinkFactories` | `typed/scaladsl/ActorSourceSinkSpec.scala` | ActorSink should :: accept messages |
| 150 | `javadsl/SinkTest.java` | `actorRefWithBackpressureMustAcceptWiderFailureFunction` | `scaladsl/ActorRefBackpressureSinkSpec.scala` | An ActorRefBackpressureSink must :: signal failure on abrupt termination |
| 151 | `javadsl/SinkTest.java` | `mustBeAbleToCombineRestWithConcreteSinkList` | `scaladsl/SinkSpec.scala` | A Sink must :: combine many sinks to one |
| 152 | `javadsl/SinkTest.java` | `mustBeAbleToCombine` | `scaladsl/SinkSpec.scala` | A Sink must :: combine many sinks to one |
| 153 | `javadsl/SinkTest.java` | `mustBeAbleToUseCombineMat` | `scaladsl/SinkSpec.scala` | A Sink must :: combine two sinks with combineMat |
| 154 | `javadsl/SinkTest.java` | `mustBeAbleToUseCombineMany` | `scaladsl/SinkSpec.scala` | A Sink must :: combine many sinks to one |
| 155 | `javadsl/SinkTest.java` | `mustBeAbleToUseContramap` | `scaladsl/SinkSpec.scala` | A Sink must :: support contramap |
| 156 | `javadsl/SinkTest.java` | `mustBeAbleToUsePreMaterialize` | `scaladsl/SinkSpec.scala` | Sink pre-materialization must :: materialize the sink and wrap its exposed publisher in a Source |
| 157 | `javadsl/SinkTest.java` | `sinkForeachMustBeDocumented` | `scaladsl/SinkSpec.scala` | The foreach sink must :: illustrate println |
| 158 | `javadsl/SinkTest.java` | `sinkMustBeAbleToUseForall` | `scaladsl/PublisherSinkSpec.scala` | A PublisherSink must :: be able to use Publisher in materialized value transformation |
| 159 | `javadsl/SinkTest.java` | `sinkMustBeAbleToUseNoneMatch` | `scaladsl/SinkSpec.scala` | The none sink must :: completes with `false` when any element match |
| 160 | `javadsl/SinkTest.java` | `sinkMustBeAbleToUseForExists` | `scaladsl/SinkSpec.scala` | The exists sink must :: completes with `exists` with restart strategy |
| 161 | `javadsl/SinkTest.java` | `sinkMustBeAbleToUseCount` | `scaladsl/SinkSpec.scala` | The count sink must :: count the number of elements in the stream |
| 162 | `javadsl/SinkTest.java` | `mustBeAbleToUseSinkAsSource` | `scaladsl/CollectionSinkSpec.scala` | Sink.collection when :: using Seq as Collection must :: return a Seq[T] from a Source |
| 163 | `javadsl/SourceTest.java` | `mustBeAbleToUseFromIterable` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 164 | `javadsl/SourceTest.java` | `mustBeAbleToUseSimpleOperators` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 165 | `javadsl/SourceTest.java` | `mustBeAbleToCompleteWhenArrayIsEmpty` | `scaladsl/QueueSourceSpec.scala` | A QueueSource must :: complete the stream when :: buffer is empty |
| 166 | `javadsl/SourceTest.java` | `mustBeAbleToEmitEveryArrayElementSequentially` | `scaladsl/SourceSpec.scala` | Single Source must :: product elements with Array |
| 167 | `javadsl/SourceTest.java` | `mustBeAbleToUseItems` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 168 | `javadsl/SourceTest.java` | `mustBeAbleToUseItemsWhenEmpty` | `scaladsl/SourceSpec.scala` | Empty Source must :: complete immediately |
| 169 | `javadsl/SourceTest.java` | `mustBeAbleToUseVoidTypeInForeach` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 170 | `javadsl/SourceTest.java` | `mustBeAbleToUseVia` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 171 | `javadsl/SourceTest.java` | `mustBeAbleToUseGroupBy` | `scaladsl/FlowGroupBySpec.scala` | groupBy must :: work in normal user scenario |
| 172 | `javadsl/SourceTest.java` | `mustBeAbleToUseSplitWhen` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 173 | `javadsl/SourceTest.java` | `mustBeAbleToUseSplitAfter` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 174 | `javadsl/SourceTest.java` | `mustBeAbleToUseConcat` | `scaladsl/SourceSpec.scala` | Source of sources must :: be able to concat with flatten |
| 175 | `javadsl/SourceTest.java` | `mustBeAbleToConcatEmptySource` | `scaladsl/SourceSpec.scala` | Empty Source must :: complete immediately |
| 176 | `javadsl/SourceTest.java` | `mustBeAbleToUseConcatAll` | `scaladsl/SourceSpec.scala` | Source of sources must :: be able to concat with flatten |
| 177 | `javadsl/SourceTest.java` | `mustBeAbleToUsePrepend` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 178 | `javadsl/SourceTest.java` | `mustBeAbleToUseOnCompleteSuccess` | `scaladsl/ActorRefBackpressureSourceSpec.scala` | An Source.actorRefWithBackpressure must :: complete after receiving Status.Success |
| 179 | `javadsl/SourceTest.java` | `mustBeAbleToUseOnCompleteError` | `scaladsl/SourceSpec.scala` | Empty Source must :: complete immediately |
| 180 | `javadsl/SourceTest.java` | `mustBeAbleToUseToFuture` | `scaladsl/SourceSpec.scala` | Source.future must :: work with a successful future |
| 181 | `javadsl/SourceTest.java` | `mustBeAbleToUseSingle` | `scaladsl/SourceSpec.scala` | Single Source must :: produce element |
| 182 | `javadsl/SourceTest.java` | `mustBeAbleToUsePrefixAndTail` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 183 | `javadsl/SourceTest.java` | `mustBeAbleToUseConcatAllWithSources` | `scaladsl/SourceSpec.scala` | Source of sources must :: be able to concat with flatten |
| 184 | `javadsl/SourceTest.java` | `mustBeAbleToUseFlatMapMerge` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 185 | `javadsl/SourceTest.java` | `mustBeAbleToUseSwitchMap` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 186 | `javadsl/SourceTest.java` | `mustBeAbleToUseBuffer` | `scaladsl/QueueSourceSpec.scala` | A QueueSource must :: buffer when needed |
| 187 | `javadsl/SourceTest.java` | `mustBeAbleToUseConflate` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 188 | `javadsl/SourceTest.java` | `mustBeAbleToUseExpand` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 189 | `javadsl/SourceTest.java` | `mustProduceTicks` | `scaladsl/TickSourceSpec.scala` | A Flow based on tick publisher must :: produce ticks |
| 190 | `javadsl/SourceTest.java` | `mustBeAbleToUseMapFuture` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 191 | `javadsl/SourceTest.java` | `mustBeAbleToUseMapAsyncPartitioned` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 192 | `javadsl/SourceTest.java` | `mustBeAbleToUseMapAsyncPartitionedUnordered` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 193 | `javadsl/SourceTest.java` | `mustBeAbleToUseCollectType` | `scaladsl/FlowCollectTypeSpec.scala` | A CollectType must :: collectType with references |
| 194 | `javadsl/SourceTest.java` | `mustWorkFromFuture` | `scaladsl/SourceSpec.scala` | Source.future must :: work with a successful future |
| 195 | `javadsl/SourceTest.java` | `mustWorkFromFutureVoid` | `scaladsl/SourceSpec.scala` | Source.future must :: work with a successful future |
| 196 | `javadsl/SourceTest.java` | `mustWorkFromRange` | `scaladsl/SourceSpec.scala` | Range Source must :: emit inclusive and exclusive ranges |
| 197 | `javadsl/SourceTest.java` | `mustWorkFromRangeWithStep` | `scaladsl/SourceSpec.scala` | Range Source must :: emit inclusive and exclusive ranges |
| 198 | `javadsl/SourceTest.java` | `mustWorkFromRangeWithNegativeStep` | `scaladsl/SourceSpec.scala` | Range Source must :: emit inclusive and exclusive ranges |
| 199 | `javadsl/SourceTest.java` | `mustWorkFromEmptyRange` | `scaladsl/SourceSpec.scala` | Range Source must :: emit stepped and empty ranges |
| 200 | `javadsl/SourceTest.java` | `mustRepeat` | `scaladsl/SourceSpec.scala` | Repeat Source must :: repeat example |
| 201 | `javadsl/SourceTest.java` | `mustRepeatForDocs` | `scaladsl/SourceSpec.scala` | Repeat Source must :: repeat example |
| 202 | `javadsl/SourceTest.java` | `mustBeAbleToUseQueue` | `scaladsl/QueueSourceSpec.scala` | A QueueSource must :: be reusable |
| 203 | `javadsl/SourceTest.java` | `mustBeAbleToUseActorRefSource` | `scaladsl/ActorRefSourceSpec.scala` | A ActorRefSource must :: buffer when needed |
| 204 | `javadsl/SourceTest.java` | `mustBeAbleToUseStatefulMaponcat` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 205 | `javadsl/SourceTest.java` | `mustBeAbleToUseStatefulMap` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 206 | `javadsl/SourceTest.java` | `mustBeAbleToUseDropRepeated` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 207 | `javadsl/SourceTest.java` | `mustBeAbleToUseAggregateWithBoundary` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 208 | `javadsl/SourceTest.java` | `mustBeAbleToUseStatefulMapAsDropRepeated` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 209 | `javadsl/SourceTest.java` | `mustBeAbleToUseMapWithResource` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 210 | `javadsl/SourceTest.java` | `mustBeAbleToUseMapWithAutoCloseableResource` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 211 | `javadsl/SourceTest.java` | `mustBeAbleToUseFoldWhile` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 212 | `javadsl/SourceTest.java` | `mustBeAbleToUseIntersperse` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 213 | `javadsl/SourceTest.java` | `mustBeAbleToUseIntersperseAndConcat` | `scaladsl/SourceSpec.scala` | Source of sources must :: be able to concat with flatten |
| 214 | `javadsl/SourceTest.java` | `mustBeAbleToUseInterleaveAll` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 215 | `javadsl/SourceTest.java` | `mustBeAbleToUseDropWhile` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 216 | `javadsl/SourceTest.java` | `mustBeAbleToUseTakeWhile` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 217 | `javadsl/SourceTest.java` | `mustBeAbleToRecover` | `scaladsl/SourceSpec.scala` | recoverWithRetries must :: retry when exceptions occur |
| 218 | `javadsl/SourceTest.java` | `mustBeAbleToCombine` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine from many inputs with simplified API |
| 219 | `javadsl/SourceTest.java` | `mustBeAbleToCombineMat` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine from two inputs with combinedMat and take a materialized value |
| 220 | `javadsl/SourceTest.java` | `mustBeAbleToCombineN` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine from many inputs with simplified API |
| 221 | `javadsl/SourceTest.java` | `mustBeAbleToCombineSingleSourceWithMergeLatest` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine single source with MergeLatest should emit wrapped elements |
| 222 | `javadsl/SourceTest.java` | `mustBeAbleToZipN` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 223 | `javadsl/SourceTest.java` | `mustBeAbleToZipWithN` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 224 | `javadsl/SourceTest.java` | `mustBeAbleToCombineRestWithConcreteSourceList` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine empty sources list should produce empty source |
| 225 | `javadsl/SourceTest.java` | `mustBeAbleToZipNWithConcreteSourceList` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 226 | `javadsl/SourceTest.java` | `mustBeAbleToZipWithNWithConcreteSourceList` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 227 | `javadsl/SourceTest.java` | `mustBeAbleToMergePrioritizedNWithConcreteSourceList` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine single source with MergePrioritized should still work (type-preserving) |
| 228 | `javadsl/SourceTest.java` | `mustAcceptConcreteIterableFunctionsInSourceAndSubSourceMapConcat` | `scaladsl/SourceWithContextSpec.scala` | A SourceWithContext must :: pass through contexts via mapConcat |
| 229 | `javadsl/SourceTest.java` | `subSourceRecoverWithMustAcceptConcreteSourcePartialFunction` | `io/FileSourceSpec.scala` | FileSource must :: read partial contents from a file |
| 230 | `javadsl/SourceTest.java` | `subSourceRecoverWithRetriesMustAcceptConcreteSourcePartialFunction` | `scaladsl/SourceSpec.scala` | recoverWithRetries must :: should retry on a failed source |
| 231 | `javadsl/SourceTest.java` | `mustAcceptConcreteFanInStrategyInCombine` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine using Concat strategy 3 inputs with simplified API |
| 232 | `javadsl/SourceTest.java` | `mustAcceptNonListIterablesOfSources` | `scaladsl/SourceSpec.scala` | Composite Source must :: combine empty sources list should produce empty source |
| 233 | `javadsl/SourceTest.java` | `mustAcceptWiderAndNarrowerTypesInSourceFactories` | `scaladsl/NeverSourceSpec.scala` | The Never Source must :: never completes |
| 234 | `javadsl/SourceTest.java` | `mustAcceptConcreteSourceCreatorsInRecoverWith` | `scaladsl/SourceSpec.scala` | recoverWithRetries must :: should retry on a failed source |
| 235 | `javadsl/SourceTest.java` | `mustBeAbleToZipAll` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 236 | `javadsl/SourceTest.java` | `createEmptySource` | `scaladsl/SourceSpec.scala` | Empty Source must :: complete immediately |
| 237 | `javadsl/SourceTest.java` | `cycleSourceMustGenerateSameSequenceInRepeatedFashion` | `scaladsl/SourceSpec.scala` | Cycle Source must :: continuously generate the same sequence |
| 238 | `javadsl/SourceTest.java` | `cycleSourceMustThrow` | `scaladsl/SourceSpec.scala` | Cycle Source must :: throw an exception in case of empty iterator |
| 239 | `javadsl/SourceTest.java` | `mustBeAbleToUseMerge` | `scaladsl/SourceSpec.scala` | Composite Source must :: merge from many inputs |
| 240 | `javadsl/SourceTest.java` | `mustBeAbleToUseZipWith` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 241 | `javadsl/SourceTest.java` | `mustBeAbleToUseZip` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 242 | `javadsl/SourceTest.java` | `mustBeAbleToUseMerge2` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 243 | `javadsl/SourceTest.java` | `mustBeAbleToUseMerge3` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 244 | `javadsl/SourceTest.java` | `mustBeAbleToUseInitialTimeout` | `impl/TimeoutsSpec.scala` | InitialTimeout must :: fail if no initial element passes until timeout |
| 245 | `javadsl/SourceTest.java` | `mustBeAbleToUseCompletionTimeout` | `impl/TimeoutsSpec.scala` | CompletionTimeout must :: fail if not completed until timeout |
| 246 | `javadsl/SourceTest.java` | `mustBeAbleToUseIdleTimeout` | `impl/TimeoutsSpec.scala` | IdleTimeout must :: fail if time between elements is too large |
| 247 | `javadsl/SourceTest.java` | `mustBeAbleToUseIdleInject` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 248 | `javadsl/SourceTest.java` | `mustBeAbleToUseThrottle` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 249 | `javadsl/SourceTest.java` | `mustBeAbleToUseAlsoTo` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 250 | `javadsl/SourceTest.java` | `mustBeAbleToUseAlsoToWithPropagateCancellation` | `scaladsl/LazySourceSpec.scala` | Source.lazySource must :: propagate downstream cancellation cause when inner source has been materialized |
| 251 | `javadsl/SourceTest.java` | `mustBeAbleToUseAlsoToAll` | `scaladsl/SourceWithContextSpec.scala` | A SourceWithContext must :: pass through all data when using alsoTo |
| 252 | `javadsl/SourceTest.java` | `mustBeAbleToUseDivertTo` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 253 | `javadsl/SourceTest.java` | `mustBeAbleToUsePreMaterialize` | `scaladsl/SourceSpec.scala` | Source pre-materialization must :: materialize into source |
| 254 | `javadsl/SourceTest.java` | `mustBeAbleToUseMaterializeIntoSource` | `scaladsl/SourceSpec.scala` | Source pre-materialization must :: materialize into source |
| 255 | `javadsl/SourceTest.java` | `mustProperlyIterate` | `scaladsl/SourceSpec.scala` | Iteratee Source must :: be able to iterate properly |
| 256 | `javadsl/SourceTest.java` | `mustRunSourceAndIgnoreElementsItOutputsAndOnlySignalTheCompletion` | `scaladsl/SourceSpec.scala` | A Source.run must :: ignore elements it outputs and only signal the completion of the processing |
| 257 | `javadsl/SourceTest.java` | `mustRunSourceAndIgnoreElementsItOutputsAndOnlySignalTheCompletionWithMaterializer` | `scaladsl/SourceSpec.scala` | A Source.run must :: ignore elements it outputs and only signal the completion of the processing |
| 258 | `javadsl/SourceTest.java` | `mustGenerateAFiniteFibonacciSequenceAsynchronously` | `scaladsl/SourceSpec.scala` | Unfold Source must :: generate a finite fibonacci sequence asynchronously |
| 259 | `javadsl/SourceTest.java` | `iterateTest` | `scaladsl/SourceSpec.scala` | Iteratee Source must :: be able to iterate properly |
| 260 | `javadsl/SourceTest.java` | `flattenOptional` | `scaladsl/SourceSpec.scala` | Source of sources must :: be able to concat with flatten |
| 261 | `javadsl/SourceTest.java` | `flattenOptionalOptional` | `scaladsl/SourceSpec.scala` | Source of sources must :: be able to concat with flatten |
| 262 | `javadsl/SourceTest.java` | `useFlatMapPrefix` | `scaladsl/SourceSinkSpec.scala` | Sink.toSeq must :: Can use with mapMaterializedValue |
| 263 | `javadsl/SourceTest.java` | `useFlatMapPrefixSubSource` | `scaladsl/SourceSpec.scala` | Iterator Source must :: use decider when iterator throws |
| 264 | `javadsl/SourceTest.java` | `zipWithIndex` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 265 | `javadsl/SourceTest.java` | `zipWithIndexOnSubSource` | `scaladsl/SourceSpec.scala` | ZipN Source must :: properly zipN |
| 266 | `javadsl/SourceTest.java` | `createSourceWithCreateMethod` | `scaladsl/BoundedSourceQueueSpec.scala` | BoundedSourceQueue should :: can be used to create create method |
| 267 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorComplete` | `scaladsl/SourceSpec.scala` | Empty Source must :: complete immediately |
| 268 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorContinue` | `scaladsl/FlowFilterSpec.scala` | A Filter must :: continue if error |
| 269 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorResume` | `scaladsl/FailedSourceSpec.scala` | The Failed Source must :: emit error immediately |
| 270 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorCompleteWithDedicatedException` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 271 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorContinueWithDedicatedException` | `scaladsl/FlowOnErrorContinueSpec.scala` | A onErrorContinue must :: can complete with dedicated exception type |
| 272 | `javadsl/SourceTest.java` | `mustBeAbleToOnErrorResumeWithDedicatedException` | `scaladsl/UnfoldResourceSourceSpec.scala` | Unfold Resource Source must :: continue when Strategy is Resume and exception happened |
| 273 | `javadsl/SourceTest.java` | `mustBeAbleToFailWhenExceptionTypeNotMatch` | `scaladsl/UnfoldResourceSourceSpec.scala` | Unfold Resource Source must :: fail when create throws exception |
| 274 | `javadsl/SourceTest.java` | `mustBeAbleToFailWhenOnErrorContinueExceptionTypeNotMatch` | `scaladsl/UnfoldResourceSourceSpec.scala` | Unfold Resource Source must :: fail when create throws exception |
| 275 | `javadsl/SourceTest.java` | `onErrorResumeMustBeAbleToFailWhenExceptionTypeNotMatch` | `scaladsl/UnfoldResourceSourceSpec.scala` | Unfold Resource Source must :: fail when create throws exception |
| 276 | `javadsl/SourceTest.java` | `mustBeAbleToCreateFromOption` | `scaladsl/SourceSpec.scala` | Source from option must :: complete immediately when None |
| 277 | `javadsl/SourceTest.java` | `mustBeAbleToMapOption` | `scaladsl/SourceSpec.scala` | Source mapOption must :: map and filter elements |
| 278 | `javadsl/SourceTest.java` | `mustAcceptConcreteSourceCreatorsInRestartSource` | `scaladsl/SourceSpec.scala` | Iterator Source must :: restart iterator factory when iterator factory throws and decider restarts |
| 279 | `javadsl/SourceTest.java` | `mustAcceptGraphsOfNarrowerAndWiderElementTypes` | `scaladsl/SourceSpec.scala` | Single Source must :: produce element |
| 280 | `javadsl/SourceTest.java` | `mustAcceptFlowsEmittingASubtypeOfTheResultingElementType` | `scaladsl/SourceSpec.scala` | Single Source must :: produce element |
| 281 | `javadsl/SourceWithContextTest.java` | `mustPassContextThroughAdditionalFilteringOperators` | `scaladsl/SourceWithContextSpec.scala` | A SourceWithContext must :: pass through contexts using additional filtering operators |
| 282 | `javadsl/SourceWithContextTest.java` | `mustPassContextThroughTruncatingOperators` | `scaladsl/SourceWithContextSpec.scala` | A SourceWithContext must :: pass through contexts using truncating operators |
| 283 | `javadsl/SourceWithContextThrottleTest.java` | `mustBeAbleToUseThrottle` | `scaladsl/FlowWithContextThrottleSpec.scala` | throttle() on FlowWithContextOps must :: on FlowWithContext must :: work for the happy case |
| 284 | `javadsl/TcpTest.java` | `mustWorkInHappyCase` | `io/TcpSpec.scala` | Outgoing TCP stream must :: work in the happy case |
| 285 | `javadsl/TcpTest.java` | `mustReportServerBindFailure` | `io/TcpSpec.scala` | TCP listen stream must :: bind and unbind correctly |
| 286 | `javadsl/TcpTest.java` | `mustReportClientConnectFailure` | `io/TcpSpec.scala` | Outgoing TCP stream must :: work when client closes write, then remote closes write |
| 287 | `typed/javadsl/CustomGuardianAndMaterializerTest.java` | `createCustomActorLevelMaterializer` | `ActorMaterializerSpec.scala` | ActorMaterializer must :: not suffer from deadlock |
