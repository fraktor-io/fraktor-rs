# Issue #2504: Make stream blueprints `Clone` so they can be materialized and embedded any number of times (Stage 1 design document)

English | [日本語](issue-2504-stream-blueprint-reuse.ja.md)

Status: Unapproved. Version 4 (revised after verifying the 4 remaining design findings from the Version 3 vs. prototype cross-check (`check-v3.md`) with prototype tests and Quint). Stage 2 (implementation) will not start until the owner approves this design. Q1 in Section 11 was decided in favor of Option B by owner ruling.

- Target issue: #2504 (parent investigation: #2500)
- Owner ruling: comment on #2500 (2026-12-12). Adopt Option A only. Do not adopt Option B (unifying the internal representation onto Traversal) or Option C (phased migration).
- `main` at the time of writing: `71ce8cb85` (stream crates are unchanged from Version 1 at `0502caf7c`)
- Reviews: the Version 1 review is recorded in the independent design review log (`2504-design-review/review.md`), the Version 2 re-review in `review-2.md` in the same location, and the Version 3 vs. prototype cross-check in `check-v3.md`. Disposition of each finding is in Section 12.
- Prototype report: `proto.md` in the same location (prototype source and diff in `proto-src/`). References written as "prototype: `<test_name>`" in this document refer to tests in the throwaway crate `proto-2504` from that report that passed under `cargo test`. The prototype did not rewrite kernel stages themselves; linear stages were represented by a wrapper that recreates the existing kernel stage on each materialization.
- Upstream reference: Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`). Production code under `stream/src/main/scala/org/apache/pekko/stream/` is abbreviated `P:`, and tests under `stream-tests/src/test/scala/org/apache/pekko/stream/` are abbreviated `T:`. In fraktor, `crates/stream/kernel/src/` is abbreviated `K:`, `crates/stream-testkit/bundle/` is abbreviated `TK:`, and `crates/stream/bundle/src/` is abbreviated `S:`. Unmerged code is cited with its commit SHA.

Changes in Version 4 (the 4 design findings from `check-v3.md`; each was first confirmed by a prototype test to diverge from upstream under the Version 3 design before being fixed):

1. Pass the target materialization environment (supervisor, and so on) to stage creation. Add `ClosedGraph::materialize(&self, env)` and `cx: &CreateContext` (inherited attributes and materialization environment) to the stage creation entry point (Sections 4.2, 4.3, and 6).
2. Let linear stages declare their own input, output, and materialized value types via associated types (`In`, `Out`, and `Mat` on `TypedFlowStage`). Remove any entry point where the caller chooses types to wrap a type-erased stage. Use distinct stage types for single and shared KillSwitch (Sections 4.2, 4.3, and 6).
3. Provide a source blueprint entry point that can be passed to both the main stream and the recovery branch. The recovery function returns the same source blueprint type as the main stream. Keep `RecoverSource` internal (Sections 4.4, 5.2, and 7.1).
4. Have shapes enumerate their own ports; `build_partial` verifies that the set of open ports matches the set of ports exposed by the shape, and `connect` verifies that the referenced ports exist (Section 4.2).

Items to verify during Stage 2 implementation are summarized in Section 9.6.

Changes in Version 3 (the 9 items from `proto.md` Section 7, and their sections):

1. Replaced the value expression (`MatExpr`) with a single-use value handle (`Mat<M>`) and a value operation list recorded in embedding order and executed completely on each materialization (Section 4.2).
2. Execute the user builder block only once in `PartialGraph::create`; embedding copies stages, wiring, value operations, and shape while renumbering indices (Section 4.2).
3. Unified stage creation into a single signature taking inherited attributes and returning `Result`, changing it together with #2517 (Section 4.3). Dropped the companion trait and blanket impl.
4. Use `StageRef` for sharing stages and place the typed facade for linear stages on top of the handle (Section 4.2).
5. Register with external targets in `pre_start` and unregister via `Drop` on a guard owned by the logic. The materialized value of a shared KillSwitch is the switch itself (Section 6).
6. Return observation handles and state as materialized values (Section 6). Added `create_logic<T>` and `create_logics` to the recount script (Section 8.3).
7. Represent reentrancy by recreating the same blueprint from a `RecoverSource` factory (Section 4.4).
8. Split the Quint spec per invariant to fit within 48 seconds, and added 3 pitfalls hit during prototyping to the authoring rules (Sections 9.1 and 9.2).
9. The current kernel `GraphStage` does not accept attributes. Migrate all stages at once under the signature change in item 3 (Section 4.3).

## 1. Purpose and scope

In upstream Pekko, the same blueprint can be materialized any number of times and embedded in multiple places within one graph. Distinct materializations share neither stage state nor materialized values. In fraktor, blueprints consume values via `FnOnce` and can only be used once. Eleven already-ported tests recreate blueprints on each run, hiding this difference.

What this design fixes:

- Make the 4 DSL types (`Source`, `Flow`, `Sink`, `RunnableGraph`) and graph components (`StageNode`, `PartialGraph`, and `GraphFragment` from #2499) `Arc`-shared and `Clone`.
- Unify stage creation across the 4 stage traits into one signature: `create_logic_and_materialized_value(&self, ..., cx: &CreateContext<'_>) -> Result<(StageLogic, Self::Mat), StreamError>`. `cx` carries inherited attributes (#2517) and the target materialization environment. Deliver inherited attributes, the materialization environment, and materialization-time failure in the same change (Sections 4.2 and 4.3).
- Create stage logic, materialized values, and value transforms/combinations at materialization time rather than embedding time (Section 3). Represent values with single-use handles (`Mat<M>`), and execute the value operations recorded by the builder in embedding order on every materialization (Section 4.2).
- Restore the 11 tests that currently hide this difference so they reuse the same blueprint as upstream does (10 in this PR; the 11th is split out to #2516, see Q1).
- Lock down state isolation across materializations with Quint, 1:1 MBT, and negative controls.

Out of scope:

- Unifying onto Traversal (Option B). Keep the dual structure of DSL closures and Traversal. The value operations added to `GraphDsl` (Section 4.2) stay encapsulated inside `GraphDsl` and do not change the internal representation of the 4 DSL types.
- Any change that alters upstream-observable behavior. Everything upstream shares across materializations (user functions and state they capture, externally passed resources, shared KillSwitch) remains shared in fraktor.
- Backward-compatibility aliases or re-exports. Remove the old `FnOnce` shapes in one PR.
- Breaking `no_std`, adding external dependencies, adding `parking_lot`, or adding test-only hooks to production code.

## 2. Where upstream creates each object

| Object created | When created | Upstream `file:line` |
|---|---|---|
| Stage logic (`GraphStageLogic`) | Materialization time. The materializer calls `createLogicAndMaterializedValue` for each atomic module | `P:impl/PhasedFusingActorMaterializer.scala:532-541` (`MaterializeAtomic`), `:739-746` (`materializeAtomic`) |
| Stage materialized value | Same call, created together with the logic | `P:stage/GraphStage.scala:56-70` (`GraphStageWithMaterializedValue`), `:121-126` (`GraphStage` returns `NotUsed`) |
| Value transform (`mapMaterializedValue`) and combination (`Keep`, `combine`) | Materialization time. Evaluates `Transform` and `Compose` on the materialized value stack | `P:impl/PhasedFusingActorMaterializer.scala:552-563` |
| Embedding (`Builder.add`) | Construction time copies the shape and registers the module only. Does not create values | `P:scaladsl/Graph.scala:1725-1733` (`shape.deepCopy()` and `traversalBuilder.add`), `:1735-1753` (transforms and combines are also only registered) |
| `b.materializedValue` | Construction time registers `Source.maybe`; materialization-time combination pushes the graph's value through it | `P:scaladsl/Graph.scala:1787-1791` |
| Value sequence of `GraphDSL.create(graphs)` | Construction time registers combinations; materialization time constructs the sequence | `P:scaladsl/Graph.scala:1689-1699` |
| `fromMaterializer` factory | `preStart` of the materialized logic. The materialized value future is created with the logic | `P:scaladsl/Source.scala:400-401`, `P:impl/SetupStage.scala:97,115-117` |
| `fromIterator` iterator | First pull. Recreated on supervision `Restart` | `P:impl/fusing/IteratorSource.scala:44-50,60-66,74-78` |
| `fromInputStream` and `fromOutputStream` resources | `preStart`. `Promise[IOResult]` is created with the logic | `P:impl/io/InputStreamSource.scala:51-52,61-63`, `P:impl/io/OutputStreamGraphStage.scala:41-42,49-51` |
| Compressor | When creating the logic | `P:impl/io/compression/CompressionUtils.scala:31-37` |
| `keepAlive` injected element | Calls `inject()` on each injection | `P:impl/Timers.scala:238,295` |
| `ByteStringParser` initial step | `startWith` per logic | `P:impl/io/ByteStringParser.scala:37-43` |
| `recoverWith` recovery source | When recovery is decided. Iterator sources are created at that moment | `P:impl/fusing/Ops.scala:2373-2412` |
| User functions (`f` in `map(f)`, etc.) | Once when creating the blueprint. All materializations receive the same function | `P:impl/fusing/Ops.scala:60` (`Map(f)` is an immutable blueprint holding `f`), `T:scaladsl/GraphMatValueSpec.scala:277-279` (`matGen` is shared across 2 materializations) |
| Accepted TCP incoming connection flow | Can be materialized only once. Second attempt throws `IllegalStateException` | `P:impl/io/TcpStages.scala:526,544-545` |
| Outgoing TCP connection | New attempt per materialization | `P:impl/io/TcpStages.scala:564,579-583` |
| `KillSwitches.single` switch | Created per materialization | `P:KillSwitch.scala:53-54,89` |
| `SharedKillSwitch` | Created once outside the blueprint; all materializations use the same switch | `P:KillSwitch.scala:45,257,290-299` |

Observations promised by upstream tests:

- Embedding the same blueprint in two places and running it in two streams does not share state. `T:scaladsl/FlowThrottleSpec.scala:73-79` ("If there is accidental shared state then we would not be able to pass through the single element").
- Each materialization creates a fresh value, and that value flows out of the `b.materializedValue` outlet. `T:scaladsl/GraphMatValueSpec.scala:276-293`.
- When the same blueprint is embedded multiple times, value combination runs for each embedding. `T:scaladsl/GraphMatValueSpec.scala:95-119`.
- A factory may be called twice within a single materialization (`Restart`). `T:scaladsl/SourceSpec.scala:595-620`.

## 3. Chosen boundary

**Embedding only records; materialization creates everything.** Stage logic, stage materialized values, value transforms and combinations, and factory products are all created at materialization time for that materialization alone. Embedding (`GraphDsl::add`, `add_mat`, `add_partial`) and composition (`to_mat`, `via`, `Mat` transforms and combinations) only copy shapes and record creation recipes and value operations. User construction (corresponding to the `GraphDSL.create` block) executes only once when creating the blueprint (`PartialGraph::create`). We discard Version 1's `GraphFragment` that materialized values at embedding time (#2499 `8e0fe18dd`), Version 1's restriction U9 ("exclude value-bearing components from `PartialGraph` reuse"), and Version 2's root-evaluated `Clone` value expression (`MatExpr`).

A blueprint holds only construction recipes (`Arc` closures, `Arc` of stage blueprints, factories), immutable configuration, user functions, and externally supplied resources. Implement `Clone` manually so it only clones `Arc` handles and configuration (do not use `#[derive(Clone)]`, which adds `Clone` bounds on type parameters).

Under this boundary, the table below specifies what each entry point shares and what it creates per materialization. Creation timing matches upstream in Section 2.

| Entry point | Kept in blueprint (shared across materializations) | Created per materialization | When created | Upstream |
|---|---|---|---|---|
| `Source::single`, `from_vec`, `from_vec_then_fail`, `failed` | Elements and failure value (shared via `Arc`, cloned when emitted) | Output boundary (`ActorOutputBoundary`) and cloned elements fed into it | Materialization (when invoking `build` closure) | `P:scaladsl/Source.scala:413-446,479,602` |
| `Source::from_publisher`, `Sink::from_subscriber` | Supplied publisher / subscriber (same instance used) | Wrapper (`RetainedPublisher`) and subscription | Materialization | `P:scaladsl/Source.scala:287`, `P:scaladsl/Sink.scala:179` |
| `from_materializer` on `Source`, `Flow`, `Sink` | Factory | Blueprint returned by the factory and its materialization | Materialization (current fraktor runs inside `build` closure; upstream runs in `preStart`; both are within that materialization, so left unchanged) | `P:impl/SetupStage.scala:97,115-117` |
| `Sink::as_publisher(false)` | None | `VirtualPublisher` (`K:kernel/dsl/sink.rs:50`) | Materialization | `P:scaladsl/Sink.scala:307` |
| `Flow::from_function` | User function, value `mat` | Transform closure (calls shared function), clone of `mat` | Materialization | `P:scaladsl/Flow.scala:459` |
| `RunnableGraph::new`, `with_attr_runner`, `map_materialized_value`, `run` | Closure and transform function | Materialized value and transform result | Materialization | `P:scaladsl/Flow.scala:784,800` |
| Junctions (`Balance`, `Broadcast`, `Merge`, `MergePrioritized`, `Partition`, `Concat`, `Interleave`, `Detacher`) | Counts, config, `partitioner` | Logic and `Arc<LockCell<...State>>` | Materialization (`create_logic(&self)`) | `P:scaladsl/Graph.scala:100-111,343-354,469-482,647-695,873-880,1006-1017,1411-1423` |
| `GraphDsl::add`, `add_mat`, `add_partial`, `PartialGraph::create` | Stage blueprint `Arc` (`StageRef`), wiring, value ops (Section 4.2) | Logic and value per embedding, transform/combine results (discarded branches also run in order) | Materialization (`ClosedGraph::materialize`); user block runs once at blueprint creation | `P:scaladsl/Graph.scala:1689-1699,1725-1753`, `P:impl/PhasedFusingActorMaterializer.scala:532-563` |
| User functions in linear stages (`MapStage`, `RecoverStage`, etc., Section 5.3) | User function | Logic, supervision state, effective attributes | Materialization | `P:impl/fusing/Ops.scala:60,279,327` |
| `ThrottleStage` and 9 `async_time` builders | Rate, duration, user functions | Tokens, pending elements, timers | Materialization (`build_stage_logic(&self)`) | `P:impl/Throttle.scala:39,61` |
| `KeepAliveStage` | Factory for injected element | Deadline and injection state | Logic at materialization; element on each injection | `P:impl/Timers.scala:238,295` |
| `RetryFlow`, `RetryFlowCoordinator` | Inner builder, `decide_retry`, backoff config, jitter seed | Coordinator state, jitter sequence (derived from seed) | Materialization | `P:scaladsl/RetryFlow.scala:51-61`, `P:impl/RetryFlowCoordinator.scala:45,62` |
| `FlowWithContext` | Sequence of stage-builder functions | Sequence of stages (`take_while` completion, `drop` remaining, `drop_repeated_with` previous value, `limit_weighted` remaining budget) | Materialization | `P:scaladsl/FlowWithContext.scala:37` |
| `ExpandStage` | User function, `initial` | Current iterator | Materialization | `P:impl/fusing/Ops.scala:1219` |
| `BatchStage` | `seed`, `aggregate`, `cost` | Aggregated value | Materialization | `P:impl/fusing/Ops.scala:1057` |
| `ByteStringParserStage` | Factory for initial step | Initial step and subsequent steps | When creating logic | `P:impl/io/ByteStringParser.scala:37-43` |
| 4 framing stages | Delimiter, length, user function | Buffer and parse state | Materialization | `P:scaladsl/Framing.scala:209-222,376-399` |
| 4 I/O stages (`InputStreamSourceStage`, `OutputStreamSinkStage`, `FileSourceStage`, `FileSinkStage`) | Resource factory, or opener and path | `IoResultFuture` (value), resource | Value at materialization; resource in `pre_start` | `P:impl/io/InputStreamSource.scala:51-63`, `P:impl/io/OutputStreamGraphStage.scala:41-51` |
| `ForeachSink` | User function | Completion value (corresponding to `Future[Done]`) | Materialization | `P:scaladsl/Sink.scala:343-344` |
| `OnCompleteSink` | User function | Notified flag | Materialization | `P:scaladsl/Sink.scala:560-592` |
| `RecoverWithStage`, `RecoverSource` | Recovery function, recovery source blueprint (factory) | Attempt counter state, recovery iterator | Logic at materialization; iterator when recovery is decided | `P:impl/fusing/Ops.scala:2355,2373-2412` |
| Testkit `GraphSeqSink` | None (recording buffer moves to materialized value, Section 4.2) | Recording buffer (materialized value) | Materialization | `P:impl/Sinks.scala:230-242` (`SeqStage`) |
| Testkit `GraphVecSource` | Element sequence | Sequence of elements to emit | Materialization | `P:scaladsl/Source.scala:437` |
| Streams landing before freeze (TCP, KillSwitch, ActorRef sink/source, Split, GroupBy, FlattenMerge, PrefixAndTail, SubFlowMerge, mapAsync) | Section 6 | Section 6 | Section 6 | Section 6 |

Verified in the prototype: embedding the same blueprint in two places and running it in two streams does not share stage state (prototype: `reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams`). Materializing the same closed graph twice produces distinct values per embedding and per materialization (prototype: `reuse_work_with_5_way_balance`, `v3_nested_partial_embedded_twice_has_its_own_values`). Placing an observation value inside the blueprint causes two materializations to count into one shared counter (prototype: `v2_observer_in_blueprint_is_shared_by_runs`).

Objects created by the library for materialization are the "Created per materialization" column above and are never shared across materializations. Values captured by user functions, externally supplied resources, shutdown of the same materializer, and a shared KillSwitch apply across materializations in upstream as well, so fraktor shares them too (`K:kernel/materializer/stream_materializer.rs:129-135`, `P:KillSwitch.scala:257-290`).

## 4. Type shapes

### 4.1 The 4 DSL types

Change the internal closure types as follows. Because the current closures do not require `Send`, do not add `Send` or `Sync`.

| Type (`file:line` on `main`) | Before | After |
|---|---|---|
| `Source<Out>` (`K:kernel/dsl/source.rs:31,57`) | `Box<dyn FnOnce(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>` | `Arc<dyn Fn(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>` |
| `Flow<In, Out, Mat>` (`K:kernel/dsl/flow.rs:25-26,29`) | `Box<dyn FnOnce(...) -> Result<(Box<dyn FnMut(In) -> Out + Send>, Mat), StreamError>>` | Outer closure becomes `Arc<dyn Fn(...)>`. Inner transform closure belongs to one materialization and stays `FnMut` |
| `Sink<In, Mat>` (`K:kernel/dsl/sink.rs:30,33`) | `Box<dyn FnOnce(Arc<dyn Publisher<In>>, &StreamMaterializer, &Attributes) -> Mat>` | `Arc<dyn Fn(...) -> Mat>` |
| `RunnableGraph<Mat>` (`K:kernel/dsl/runnable_graph.rs:23,26`) | `Box<dyn FnOnce(&StreamMaterializer, &Attributes) -> Mat>` | `Arc<dyn Fn(...) -> Mat>` |

- Materialization entry points take `&self`: `RunnableGraph::run(&self, ...)`, `Source::run_with(&self, sink: &Sink<Out, Mat>, ...)`, `Flow::materialize_with_attrs(&self, ...)` (public), and `Sink::materialize_with_attrs(&self, ...)` (crate-internal).
- Composition entry points (`to_mat`, `with_attributes`, `add_attributes`, `named`, `async_boundary`, `map_materialized_value`) keep taking `self`. To reuse a blueprint, call `.clone()` before composing. Upstream composition also returns a new blueprint (`P:scaladsl/Flow.scala:169`).

### 4.2 Graph components and materialization-time values

The throwaway prototype (`proto.md`) verified that the shape below typechecks and runs on the current kernel `GraphInterpreter`. Version 2's value expression (`MatExpr`) was discarded for two reasons: a cloned expression could extract the same value twice (prototype: `v2_cloned_expr_takes_one_slot_twice`), and root-driven evaluation skipped transforms on discarded branches (prototype: `v2_discarded_transform_never_runs`).

```rust
// Single-use value handle. Not Clone; carries the ID of the builder that created it.
pub struct Mat<M> { owner: BuilderId, slot: usize, _m: PhantomData<fn() -> M> }

// Stage blueprint handle. Even a non-Clone stage can be wrapped once and embedded multiple times.
pub struct StageRef<G: ?Sized>(Arc<G>); // Clone clones the Arc
impl<G: GraphStage> From<G> for StageRef<G> { /* wrap in Arc */ }

// Value operations recorded in embedding order. Executed from start to finish on every materialization.
enum MatOp { Create { node, slot }, Map { from, to, f }, Combine { left, right, to, f }, Discard { slot }, Unit { slot } }

impl GraphDsl {
  pub fn add<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> G::Shape; // records Create and Discard ops
  pub fn add_mat<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> (G::Shape, Mat<G::Mat>);
  pub fn map<M, N>(&mut self, mat: Mat<M>, f: impl Fn(M) -> N + Send + Sync + 'static) -> Result<Mat<N>, GraphWiringError>;
  pub fn combine<A, B, R>(&mut self, a: Mat<A>, b: Mat<B>, f: impl Fn(A, B) -> R + Send + Sync + 'static) -> Result<Mat<R>, GraphWiringError>;
  pub fn discard<M>(&mut self, mat: Mat<M>) -> Result<(), GraphWiringError>;
  pub fn not_used(&mut self) -> Mat<NotUsed>;
  pub fn add_partial<S: Shape, M>(&mut self, graph: &PartialGraph<S, M>) -> (S, Mat<M>);
  pub fn add_partial_with_attributes<S: Shape, M>(&mut self, graph: &PartialGraph<S, M>, attributes: &Attributes) -> (S, Mat<M>);
  pub fn build_partial<S: Shape, M>(self, shape: S, root: Mat<M>) -> Result<PartialGraph<S, M>, GraphWiringError>;
  pub fn build<M>(self, root: Mat<M>) -> Result<ClosedGraph<M>, GraphWiringError>;
}

impl<S: Shape, M> PartialGraph<S, M> { // Clone
  /// `GraphDSL.create`: executes the user block once now and produces an immutable blueprint.
  pub fn create(block: impl FnOnce(&mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError>) -> Result<Self, GraphWiringError>;
}

impl<M> ClosedGraph<M> { // Clone
  /// Executes value operations in order, creating fresh logic and values per embedding.
  /// Passes the target materialization environment to stages.
  /// If any stage fails, drops all logic and values created so far and returns Err.
  pub fn materialize(&self, env: &MaterializationEnv) -> Result<(GraphInterpreter, M), StreamError>;
}

/// Environment for a single materialization. Not stored in blueprints.
pub struct MaterializationEnv { supervisor: StreamSupervisor, timers: StageTimerRegistry, async_inputs: AsyncInputBinding }
/// Context visible when creating a stage: inherited attributes and target materialization environment.
pub struct CreateContext<'a> { pub inherited: &'a Attributes, pub env: &'a MaterializationEnv }

/// Shape: renumbers stage indices on each embedding and enumerates its exposed ports.
pub trait Shape: Sized {
  fn reindex(&self, offset: usize) -> Self;
  fn inlet_ports(&self) -> Vec<(usize, usize)>;
  fn outlet_ports(&self) -> Vec<(usize, usize)>;
}

/// Linear stage: declares its own input, output, and materialized value types.
pub trait TypedFlowStage: Send + Sync + 'static {
  type In; type Out; type Mat: Send + 'static;
  fn create_logic_and_materialized_value(&self, in_conn: usize, out_conn: usize, cx: &CreateContext<'_>)
    -> Result<(StageLogic, Self::Mat), StreamError>;
}
/// Facade for embedding a linear stage in a graph. Shape is FlowShape<S::In, S::Out>, value is S::Mat.
pub struct TypedFlow<S: TypedFlowStage>(StageRef<S>);
```

Since the unified island pipeline (#2789), `GraphDsl` records these operations as the steps of the one `Traversal` that both materializer entry points run; there is no separate `MatOp` list any more.

- **Each value is consumed once.** Because `Mat<M>` is not `Clone`, expressions that consume the same value twice cannot be written in the type system (prototype: `compile_fail` doctest and its non-cloning positive counterpart). Values from another builder are rejected with `GraphWiringError` by `map`, `combine`, and `build` (prototype: `v3_value_from_another_builder_is_rejected`).
- **Value operations execute in embedding order on every materialization.** This matches upstream traversal order (`P:impl/PhasedFusingActorMaterializer.scala:532-563`: create, transform, combine, discard in order). Transforms on discarded branches also run, and factories of later-embedded stages observe the effects of earlier transforms (prototype: `v3_discarded_transform_runs_before_later_stages_are_created`). Nothing runs at construction time. Any values remaining at the end of materialization are dropped.
- **`add` still creates the value even when discarded.** Matching upstream `Builder.add` (`P:scaladsl/Graph.scala:1725-1733`), a stage added via `add` still creates its value at materialization time so creation side effects occur. `add` records two operations: `Create` and `Discard`.
- **User construction runs once.** `PartialGraph::create(block)` executes `block` once immediately (matching upstream `GraphDSL.create`). We discard Version 2's `GraphFragment` design that called `block` on every embedding (prototype: `v2_fragment_runs_the_user_block_on_every_embedding` vs. `v3_partial_graph_runs_the_user_block_once`).
- **Embedding copies with renumbered indices.** `add_partial` copies stages, wiring, value operations, and shape while offsetting stage indices and value slots. The shape type `S` requires `Shape` (Version 3's `Reindex` plus port enumeration). Without renumbering, a second embedding points at the earlier stage (prototype: `v3_partial_graph_ports_are_renumbered_on_each_embedding`). Embedding a nested `PartialGraph` twice and materializing twice yields distinct values everywhere (prototype: `v3_nested_partial_embedded_twice_has_its_own_values`).
- **Attributes propagate on embedding.** Attributes attached via `add_partial_with_attributes` reach inner stages as `inherited` in `create_logic_and_materialized_value` (prototype: `v3_partial_graph_attributes_reach_the_stage`; verifies the #2517 signature, while attribute resolution itself is handled in #2517).
- **Wiring is validated at build time.** `connect` rejects nonexistent stages or ports with `GraphWiringError` (the Version 3 prototype only checked counts, so connecting a nonexistent port passed `build` and panicked on indexing in `materialize`). `build_partial` verifies that the builder's set of open ports equals the set of ports exposed by the shape (upstream `GraphDSL.Builder.result`, `P:scaladsl/Graph.scala:1795-1818`; `build_partial` on `main`, `K:kernel/graph_ops/graph_dsl.rs:175-199`, also checks unexposed ports here). `build` verifies via set equality that no open ports remain (prototype: `partial_graph_rejects_a_shape_that_leaves_an_open_port_out`, `connect_rejects_a_port_that_does_not_exist`; both failed under Version 3 and passed under Version 4).
- **Materialization environment is passed at materialization time.** Stage creation receives the target supervisor (plus timer registry and async input binding) from `cx.env`. Stages such as `Source.actorRef` that register an actor during materialization and return its `ActorRef` as the materialized value (9B-1 `ActorRefSource` and `ActorRefBackpressureSource`, upstream `P:impl/ActorRefSource.scala:47-71`, `P:impl/ActorRefBackpressureSource.scala:44-52`) register here. Storing a supervisor in the blueprint causes materialization in another environment to register with the original supervisor (prototype: `v3_supervisor_fixed_in_the_blueprint_registers_in_the_wrong_place`). Materializing the same blueprint in two environments registers one actor in each supervisor (prototype: `v4_source_registers_in_the_supervisor_of_each_materialization`), and registration failure fails materialization itself (prototype: `v4_registration_failure_fails_the_materialization_itself`).
- **Failure returns immediately.** If stage creation returns `Err`, `materialize` returns `Err` immediately. All logic and values created so far are dropped inside `materialize`, and neither an interpreter nor a value escapes to the caller (prototype: `v3_failed_materialization_releases_what_it_made`).
- `StageNode` (`K:kernel/graph_ops/stage_node.rs:26`) holds the factory and inherited attributes and becomes `Clone`. It does not hold the materialization environment. Its factory type is `Arc<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, Box<dyn Any + Send>), StreamError> + Send + Sync>`. `ClosedGraph::materialize(&self, env)` constructs `CreateContext { inherited: node_attrs, env }` per embedding and passes it to the factory (matching `NodeFactory` and `materialize_in` in the prototype). `Box<dyn Any>` stays encapsulated inside `GraphDsl`; the public API preserves static types via `Mat<M>`. Do not merge into Traversal's `MatValue` (avoids Option B).
- `add` still accepts stages by value (`b.add(Merge::new(2))`), so roughly 140 test call sites stay unchanged. To embed a non-`Clone` stage twice, write `let s = StageRef::from(stage); b.add(s.clone()); b.add(s);` (prototype: `reuse_work_with_5_way_balance` embeds one sink handle 5 times). Accepting `impl Into<Arc<G>>` failed type inference when passed an `Arc<G>`.
- Migrate current callers of `GraphDsl::build(self) -> GraphInterpreter` and `build_parts` (tests and testkit) to `build(root)?.materialize(&env)?`. For testkit helpers that passed parts to `GraphInterpreterSpecKit::new`, add an entry point accepting an interpreter. Tests that mutated `StageLogic` cancellation policy before startup (`TK:tests/flow_or_else_spec.rs:69-84`) will express it via pre-materialization attributes. Do not add test-only setters to the production interpreter, and do not retain the old APIs.
- `GraphDsl` is a single-use builder like upstream `Builder`, so `build` and `build_partial` keep consuming `self`.
- `GraphDsl::materialized_value()` (`P:scaladsl/Graph.scala:1787-1791`) layers on top by adding a combine operation that delivers the graph's value to that stage. It will be added in #2516 (Q1).

**Typed facade.** Input, output, and materialized value types of linear stages are fixed by the stage's own associated types (`In`, `Out`, `Mat` on `TypedFlowStage`). The graph-embedding facade `TypedFlow<S>` takes its shape `FlowShape<S::In, S::Out>` and value `S::Mat` from the stage. In the Version 3 prototype's caller-typed wrapper (`TypedFlow<I, O>`) over a type-erased stage, an `i32 -> String` stage could be embedded as `i32 -> i32`, leaving the `i32` sink receiving nothing (prototype: `v3_untyped_wrapper_accepts_a_stage_of_another_type`). Under the Version 4 facade, mismatched embeddings fail to compile while matching embeddings succeed (prototype: `compile_fail` doctest for a mismatched pair and positive doctest for a matching pair). One handle can be embedded twice in a graph and also used in a linear pipeline (prototype: `v3_one_typed_handle_embedded_twice_and_used_linearly`, rewritten onto the Version 4 facade and passing). Type-erased `dyn FlowStage` is constructed only by the library from a typed stage (prototype: `linear(&StageRef<S>)`), with no caller-typed wrapping entry point. `GraphFlow::from_flow_stage` on `main` already requires `TypedFlowStage<In = I, Out = O>` and rejects the same mismatch via doctest; move that pattern onto this facade (`K:kernel/graph_ops/graph_flow.rs:35-64,88-99`, `K:kernel/operators/typed_flow_stage.rs:21-33`).

**Linear stages with materialized values.** Give `KillSwitches.single` and `sharedKillSwitch.flow` separate stage types whose `Mat` types are `UniqueKillSwitch` and `SharedKillSwitch` respectively (the current 8B candidate uses one `KillSwitchFlow<T>` for both, `25cee69c6 K:kernel/flow_control/kill_switches.rs:29-41`, `shared_kill_switch.rs:44-49`). Single returns a fresh switch per embedding, so stopping one stream does not stop the other (prototype: `v4_single_switch_value_is_new_for_each_embedding`). Shared returns the owning switch for every embedding, so one stop stops all streams (prototype: `v4_shared_switch_value_is_the_owner_for_each_embedding`). Do not place value-bearing stages into type-erased stage sequences (`dyn FlowStage<Mat = NotUsed>`); accept value-bearing stages through `add_mat` or linear helpers that return materialized values.

**`GraphFragment`, `GraphFlow`, and `BidiFlow` from #2499.** Stop constructing via internal closures and build them on `PartialGraph`. Replace `map_materialized_value` and `combine` with `Map` and `Combine` value operations so they are not called at embedding time (fix `8e0fe18dd K:kernel/graph_ops/graph_fragment.rs:30-65,103-126`, `bidi_flow.rs:30-61`).

**Testkit `GraphSeqSink`.** Remove the recording buffer from the blueprint and create it per materialization as the materialized value (matching upstream `SeqStage` for `Sink.seq`, `P:impl/Sinks.scala:230-242`). Delete the current `Clone` design that shares the buffer (`TK:src/testkit/graph_seq_sink.rs:31-34,58-61`). Prototype `SeqSink` uses this shape.

### 4.3 The 4 stage traits

| Trait (`file:line` on `main`) | Before | After |
|---|---|---|
| `GraphStage` (`K:kernel/graph_ops/graph_stage.rs:24,38`) | `create_logic(self, in_connections, out_connections) -> StageLogic where Self: Sized`. Does not accept attributes (#2517) | `create_logic_and_materialized_value(&self, in_connections, out_connections, cx: &CreateContext<'_>) -> Result<(StageLogic, Self::Mat), StreamError>`. `type Mat: Send + 'static`. `Send + Sync + 'static` |
| `FlowStage` (`K:kernel/operators/flow_stage.rs:26,28`) | `create_logic(self: Box<Self>, in_conn, out_conn, inherited) -> StageLogic` | `create_logic_and_materialized_value(&self, in_conn, out_conn, cx) -> Result<(StageLogic, Self::Mat), StreamError>`. `type Mat`. `Send + Sync`. Carries no element types so heterogeneous stages fit in `dyn FlowStage<Mat = NotUsed>`. Input, output, and value types live on `TypedFlowStage` (`type In`, `type Out`, `type Mat`, aligned with #2499's trait of the same name); the library derives type-erased `FlowStage` from a typed stage (Section 4.2 "Typed facade", prototype `linear(&StageRef<S>)`) |
| `SinkStage` (`K:kernel/operators/sink_stage.rs:24,26`) | `create_logic(self: Box<Self>, in_conn, inherited)` | `create_logic_and_materialized_value(&self, in_conn, cx) -> Result<(StageLogic, Self::Mat), StreamError>`. `type Mat`. `Send + Sync` |
| `SourceStage` (`K:kernel/operators/source_stage.rs:24,26`) | `create_logic(self: Box<Self>, out_conn, inherited)` | `create_logic_and_materialized_value(&self, out_conn, cx) -> Result<(StageLogic, Self::Mat), StreamError>`. `type Mat`. `Send + Sync` |

**Unify stage creation into a single signature.** Drop Version 2's two-track design (keeping the current trait plus a value-returning companion trait and blanket impl). Give each trait one creation method matching upstream `createLogicAndMaterializedValue(inheritedAttributes)` (`P:stage/GraphStage.scala:56-70`):

- `&self`: creates logic any number of times from the same blueprint.
- `cx: &CreateContext`: carries inherited attributes (`cx.inherited`) and the target materialization environment (`cx.env`, Section 4.2). Current `GraphStage` accepts no attributes, so attributes attached to a `PartialGraph` do not reach inner stages (#2517). Because #2504 and #2517 modify the same signature, migrate all stages in one pass (prototype: `v3_partial_graph_attributes_reach_the_stage`). Attribute resolution itself is handled in #2517.
- `Result`: returns errors thrown by upstream `createLogicAndMaterializedValue` (such as a second materialization of an incoming TCP connection, `P:impl/io/TcpStages.scala:544-545`) as immediate materialization failure (prototype: `v3_incoming_connection_second_materialization_fails_at_once`). Version 2's design of returning failing logic made the second materialization appear to succeed (prototype: `v2_incoming_connection_second_materialization_reports_success`).
- `type Mat`: stages without a value write `type Mat = NotUsed;` (associated type defaults are not stable). Value-bearing stages write their own type. Type-erased stage lists use `dyn FlowStage<Mat = NotUsed>`. The prototype trait (`ReusableGraphStage`) used this shape and handled both existing kernel stages and value-bearing prototype stages (`SeqSink`, `SharedSwitchFlow`, `ObservedPerRun`) uniformly. With no blanket impl, Version 2's U5 (overlapping impls) disappears.

Entry points that accepted `Box<dyn FlowStage>` (`TK:src/testkit/linear_stream_probe.rs:135-206`, `S:dsl/framing.rs:32-74`, `json_framing.rs:28`) change to accept and return `Arc<dyn FlowStage>`. Helpers that materialize a single linear stream (`LinearStreamProbe::from_source_stage`, `manual_to_sink`, and others) accept value-bearing stages and return their materialized values. Passing shared stages into existing `Box<dyn FlowStage>` call sites was verified in the prototype via a wrapper (`SharedFlowStage`) (prototype: `reuse_support_resume` and other linear `reuse_*` tests).

**5 stages on `main` that create materialized values inside the blueprint.** Remove `io_result()` and `on_done`; create the value inside `create_logic_and_materialized_value` and return it as `Mat`. Keep opening resources in `pre_start`. Open, close, failure, and cancellation update only that materialization's resource and value.

| Stage (`file:line` on `main`) | Value currently in blueprint | Upstream |
|---|---|---|
| `InputStreamSourceStage` (`K:kernel/io/input_stream_source_stage.rs:39,57,64`) | `io_result: IoResultFuture` | `P:impl/io/InputStreamSource.scala:51-52` |
| `OutputStreamSinkStage` (`K:kernel/io/output_stream_sink_stage.rs:39,53,60`) | Same | `P:impl/io/OutputStreamGraphStage.scala:41-42` |
| `FileSourceStage` (`K:kernel/io/file_source_stage.rs:44,66,80`) | Same | `P:scaladsl/FileIO.scala:47,66` |
| `FileSinkStage` (`K:kernel/io/file_sink_stage.rs:40,58,73`) | Same | `P:scaladsl/FileIO.scala:88,113` |
| `ForeachSink` (`K:kernel/operators/foreach_sink.rs:27,36`) | `callback: CompletionCallback` (one-shot `on_done`) | `P:scaladsl/Sink.scala:343-344` (`Future[Done]`) |

`OnCompleteSink` has `Mat = NotUsed` in upstream too, and `callback` is a user function (`P:scaladsl/Sink.scala:560-592`). Share the function via `Fn` and store the notified flag in the logic. Preserve the current `CompletionCallback` `Option::take` property (`K:kernel/operators/completion_callback.rs:26-53`) using that flag in the logic (notify at most once per materialization, and do not notify again in `post_stop` after normal or failed completion). Upstream sets the flag after the user function returns, so test panics in the user function separately from normal completion.

**3 stages that hold mutable state by value.**

| Stage (`file:line` on `main`) | State currently in blueprint | Fix |
|---|---|---|
| `ByteStringParserStage` (`K:kernel/io/byte_string_parser_stage.rs:39,48,196`) | `initial: Box<dyn ParseStep<T>>` (`ParseStep::parse(&mut self, ...)`, `K:kernel/io/parse_step.rs:30`) | Hold an initial-step factory `impl Fn() -> P + Send + Sync` and call it when creating logic. Align `from_factory` from #2490 to the same shape |
| `ExpandStage` (`K:kernel/operators/expand_stage.rs:47-51`) | `expander: Box<dyn Expander<In, Out>>` (current iterator, `K:kernel/operators/expander.rs:22-33`) | Hold the user function in `Arc<dyn Fn>` and create `IteratorExpander` / `ExtrapolationExpander` when creating logic |
| `FlowWithContext` (`K:async_time/flow_with_context.rs:30,36-38,307`) | `node: Box<dyn ContextNode<...>>` | Hold a sequence of stage-builder functions (`Arc<dyn Fn() -> Node + Send + Sync>`) and construct stages inside `build_stage_logic(&self)` |

**`async_time` builders.** Change the 9 `build_stage_logic(self, ...)` methods and `RetryFlow::build_segment(self, ...)` (`K:async_time/`: `keep_alive_stage.rs:140`, `retry_flow_coordinator.rs:256`, `flow_with_context.rs:631`, `initial_timeout_stage.rs:76`, `throttle_stage.rs:193`, `initial_delay_stage.rs:80`, `backpressure_timeout_stage.rs:99`, `idle_timeout_stage.rs:93`, `completion_timeout_stage.rs:69`, and `retry_flow.rs:67`) to `&self`, and implement `Clone` on those types. All of them already construct their state during building (`retry_flow_coordinator.rs:267` calls `JitterDraw::new(self.jitter_seed)`).

### 4.4 Thread bounds

| Location | Bound | Reason |
|---|---|---|
| Closures of the 4 DSL types | No added bounds (`Fn` only) | Existing closures do not require `Send`, and no API sends DSL blueprints across threads |
| User functions called in stage logic (Section 4.3 stages, Section 5.3 table) | `Fn + Send + Sync` | Stored in `Arc` inside `Send + Sync` stage blueprints; preserves upstream sharing |
| Products created per materialization (iterators, parse steps, I/O resources, compressors) | No added bounds on products; `Fn + Send + Sync` on factories only | Products are used within a single logic instance |
| `inner` in `RetryFlow::with_backoff` | `Fn` (no `Send` or `Sync`). Prototype: `retry_flow_with_backoff_and_context_should_send_elements_through` and others reuse one `FAIL_EVEN` across 4 streams | Currently not `Send` (`K:async_time/retry_flow.rs:25`) and called inline inside `build_segment`. Matching DSL bounds lets it capture DSL `Flow` |
| Transform and combine functions in value operations (`GraphDsl::map`, `combine`) | `Fn + Send + Sync` | Needed so `ClosedGraph` is `Clone` and shares the same `Arc` as stage blueprints. `FnOnce` transforms capturing local values (as in #2499 `GraphFragment::map_materialized_value`) will no longer compile. Document this as a specification constraint and instruct callers to pass local state via `Arc` or atomics |

Call patterns affected by tighter bounds and how to preserve identical observations:

- User functions are shared across all materializations via `Arc<dyn Fn + Send + Sync>`. A shared function continues counting across two streams (prototype: `v3_shared_user_function_counts_across_runs` produces `1, 2` and `3, 4`). Cloning `FnMut + Clone` per materialization restarts the count (prototype: `mutant_copied_user_function_restarts_the_count` produces `1, 2` and `1, 2`) and is therefore rejected.
- Reentrancy: a `Send + Sync` user function cannot capture a DSL `RunnableGraph` (which is not `Send`; prototype: `compile_fail` doctest and its non-capturing positive counterpart). Upstream `oneThenBoom` reentrancy is represented by having the recovery function return the same source blueprint as the main stream, which the recovery stage rematerializes on each switch (Section 5.2; prototype: `v4_one_blueprint_is_the_stream_and_its_recovery`). Whether to add `Send + Sync` to DSL closures is deferred outside this PR (Section 11.2, U12).
- `FnMut` closures mutating `Cell<u32>` or captured `let mut` bindings do not satisfy `Fn + Sync`. Upstream `var attempts` (`T:scaladsl/SourceSpec.scala:595-620`) and `matGen` (`T:scaladsl/GraphMatValueSpec.scala:278`) are written by sharing an `AtomicUsize` or similar. Because upstream shares those variables across all materializations, the observed behavior is identical.
- Value-stored elements (`RecoverSource::single` and `from_vec`, `ExpandStage` `initial`, `GraphVecSource` sequence, and 4D `IntersperseStage` separator) are held in `Arc` inside `Send + Sync` stage blueprints and cloned when emitted, so they require `T: Clone + Send + Sync`. Because DSL `Source` closures do not require `Sync`, DSL `Source::single` and `from_vec` add only `Out: Clone`.
- Shared state in production code uses `LockCell` and atomics. User functions, `clone` on type parameters, and `Drop` of external resources are always called outside locks (`K:kernel/sync/lock_cell.rs:25-37,53-67`, `tools/syn-check` `lock-callback`). `spin::Mutex` is used only for test-internal state.

### 4.5 Count of implementations affected by the stage creation migration

Counts on `main` (`71ce8cb85`):

| Kind | Production (`src/`, excluding `_test.rs`) | Tests |
|---|---|---|
| `GraphStage` impls | 13 (8 kernel, 5 testkit) | 12 |
| `FlowStage` impls | 16 | 2 |
| `SinkStage` impls | 4 | 0 |
| `SourceStage` impls | 2 | 0 |
| `build_stage_logic(self)` / `build_segment(self)` | 10 | 0 |
| Total | 45 | 14 |

Items expected to land before freeze are listed in Section 6. At the time of the cross-check on `main` (`8ecb404283`, including #2499 and #2490), production impls of the 4 traits totaled 41 (`GraphStage` 17, `FlowStage` 18, `SinkStage` 4, `SourceStage` 2, up by 6 from 35 above). Recount using the script in Section 8.3 at the start of the freeze.

## 5. Cross-reference tables

### 5.1 Public entry points taking `FnOnce` (complete list on `main`)

All 58 lines matching `FnOnce` in `crates/stream/*/src` on `main` (via `git grep`, including type aliases and crate-internal calls) were classified. There are 15 blueprint entry points and 18 in-materialization entry points. The #2500 report cited "16" without a breakdown, so its exact criteria are unknown. The 15 below count public blueprint constructors that store a closure in a blueprint.

**Blueprint entry points (to be changed: 15)**

| # | fraktor entry point (`file:line`) | Upstream entry point (`file:line`) | Upstream argument kind | New shape and call timing |
|---|---|---|---|---|
| 1 | `Source::from_materializer(factory)` (`K:kernel/dsl/source.rs:162-163`) | `Source.fromMaterializer(factory)` (`P:scaladsl/Source.scala:400-401`) | Factory | `impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static`. Once per materialization. Upstream value is `Future[M]`; fraktor keeps its current value and error types (observations of `T:scaladsl/FromMaterializationSpec.scala:46-53,146-153,246-251` remain unchanged) |
| 2 | `Flow::from_materializer(factory)` (`K:kernel/dsl/flow.rs:46-47`) | `Flow.fromMaterializer(factory)` (`P:scaladsl/Flow.scala:529`) | Factory | Same |
| 3 | `Sink::from_materializer(attach)` (`K:kernel/dsl/sink.rs:75`) | No same-named method; closest is `Sink.fromGraph(g)` (`P:scaladsl/Sink.scala:151`). Used by `TK:src/testkit/test_sink.rs:27-35` | Blueprint (stage) | `impl Fn(Arc<dyn Publisher<In>>, &StreamMaterializer) -> Mat + 'static`. Once per materialization |
| 4 | `Sink::from_materializer_with_attrs(factory)` (`K:kernel/dsl/sink.rs:85-86`) | `Sink.fromMaterializer(factory)` (`P:scaladsl/Sink.scala:167`) | Factory | Same as 1 |
| 5 | `RunnableGraph::new(runner)` (`K:kernel/dsl/runnable_graph.rs:34`) | `RunnableGraph.fromGraph(g)` (`P:scaladsl/Flow.scala:784`) | Blueprint | `impl Fn(&StreamMaterializer) -> Mat + 'static`. Once per materialization |
| 6 | `RunnableGraph::with_attr_runner(attributes, runner)` (same `:40-42`) | Same | Blueprint | `impl Fn(&StreamMaterializer, &Attributes) -> Mat + 'static` |
| 7 | `RunnableGraph::map_materialized_value(self, f)` (same `:82`) | `RunnableGraph.mapMaterializedValue(f)` (`P:scaladsl/Flow.scala:800`) | Function | `impl Fn(Mat) -> Mat2 + 'static`. Once per materialization |
| 8 | `on_done` in `ForeachSink::new(f, on_done)` (`K:kernel/operators/foreach_sink.rs:34-36`) | `Future[Done]` of `Sink.foreach(f)` (`P:scaladsl/Sink.scala:343-344`) | Materialized value | Remove `on_done` and return the completion value as `Mat` per materialization |
| 9 | `OnCompleteSink::new(callback)` (`K:kernel/operators/on_complete_sink.rs:44`) | `Sink.onComplete(callback)` (`P:scaladsl/Sink.scala:560`) | Function | `impl Fn(Result<(), StreamError>) + Send + Sync + 'static`. Once at completion per materialization |
| 10 | `InputStreamSourceStage::new(factory, chunk_size)` (`K:kernel/io/input_stream_source_stage.rs:49-50`) | `StreamConverters.fromInputStream(in, chunkSize)` (`P:scaladsl/StreamConverters.scala:56`) | Factory | `impl Fn() -> Result<Box<dyn BlockingByteSourcePort>, StreamError> + Send + Sync + 'static`. Called in `pre_start` (0 times if logic is dropped without starting) |
| 11 | `OutputStreamSinkStage::new(factory, auto_flush)` (`K:kernel/io/output_stream_sink_stage.rs:46-47`) | `StreamConverters.fromOutputStream(out, autoFlush)` (`P:scaladsl/StreamConverters.scala:89`) | Factory | Same (`BlockingByteSinkPort`) |
| 12 | `inner` in `RetryFlow::with_backoff(..., inner, decide_retry)` (`K:async_time/retry_flow.rs:41-46`) | `RetryFlow.withBackoff(..., flow)(decideRetry)` (`P:scaladsl/RetryFlow.scala:51-61`) | Blueprint (`Flow`) | `impl Fn(usize, usize, usize, &StageTimerRegistry) -> StageLogic + 'static` (Section 4.4). Once per materialization. Upstream keeps `flow`'s value (`Keep.right`), while fraktor's `inner` has no value; value preservation will be added when rebuilding `RetryFlow` on `GraphFlow` |
| 13 | `StreamConverters::from_input_stream(factory)` (`S:dsl/stream_converters.rs:36-37`) | `StreamConverters.fromInputStream(in)` (`P:scaladsl/StreamConverters.scala:56`) | Factory | `impl Fn() -> io::Result<R> + Send + Sync + 'static`. Same timing as 10 |
| 14 | `StreamConverters::from_input_stream_with(factory, chunk_size)` (same `:44-45`) | Same | Factory | Same |
| 15 | `StreamConverters::from_output_stream(factory, auto_flush)` (same `:60-61`) | `StreamConverters.fromOutputStream(out, autoFlush)` (`P:scaladsl/StreamConverters.scala:89`) | Factory | `impl Fn() -> io::Result<W> + Send + Sync + 'static`. Same timing as 11 |

Factory entry points remain factories using `Fn`, matching upstream, without adding `Clone` to factories or their products.

**In-materialization entry points (stay `FnOnce`: 18)**

| fraktor entry point (`file:line`) | Upstream | Reason to keep |
|---|---|---|
| `StageLogic::set_pre_start`, `set_post_stop`, `set_post_stop_fallible` (`K:kernel/stage/stage_logic.rs:180,186,194`) | Logic `preStart` / `postStop` (`P:stage/GraphStage.scala:1681-1690`) | Once per logic lifetime |
| `FanoutPublisherBridge::set_upstream_cancel_hook` (`K:kernel/boundary/fanout_publisher_bridge.rs:210`) | fraktor-specific | Once on a materialized boundary |
| `StreamError::catching` (`K:kernel/error/stream_error.rs:74`) | fraktor-specific | Once immediately |
| `LockCell::with` (`K:kernel/sync/lock_cell.rs:54`) | fraktor-specific | Once immediately |
| `TestPublisher::expect_event_pf` (`TK:src/testkit/test_publisher.rs:120`), `TestSubscriber::expect_next_pf` (`TK:src/testkit/test_subscriber.rs:134`) | Testkit `expectEventPF` / `expectNextPF` | Once immediately |
| `AsyncTimeChain::via`, `via_segment` (`TK:src/testkit/async_time_chain.rs:58,72`) | fraktor-specific (helper to assemble one test stream) | Builds one stream once; reusable stages call `&self` builders inside the closure |
| 6 methods including `AsyncTimeProbe::manual` (`TK:src/testkit/async_time_probe.rs:201-252`) | fraktor-specific | Same |
| `AsyncTimeProbe::invoke` (`TK:src/testkit/async_time_probe.rs:353-362`) | fraktor-specific | Invokes an action once on a materialized interpreter |
| `GraphTwoStreamsSetup::new(fixture)` (`TK:src/testkit/graph_two_streams_setup.rs:45`) | fraktor-specific | Assembles one test |

`AsyncTimeChain`'s downstream builder (`async_time_chain.rs:94`, `finish`) from Version 1's table was removed because it is `pub(crate)`, and the previously omitted `AsyncTimeProbe::invoke` was added. Crate-internal `FnOnce` uses (`retained_registry.rs:25`, `completion_callback.rs:26,35`, `shared_core.rs:42`, `port_call.rs:27,37`, `graph_interpreter.rs:242,278,506`, `flow_with_context.rs:738`, `context_poll.rs:36`) also run only within one materialization or immediately. Delete `completion_callback.rs` if items 8 and 9 leave no remaining callers.

### 5.2 Entry points taking values directly

| fraktor entry point (`file:line`) | Upstream entry point (`file:line`) | Upstream argument kind | New shape |
|---|---|---|---|
| `Source::single` (`K:kernel/dsl/source.rs:66`) | `Source.single` (`P:scaladsl/Source.scala:479`) | Value | Keep value; add `Out: Clone` (Section 4.4) |
| `Source::from_vec` (`source.rs:85`) | `Source.apply(seq)` (`P:scaladsl/Source.scala:413,437`) | Value (immutable sequence) | Share sequence in `Arc`; add `Out: Clone` |
| `Source::from_vec_then_fail` (`source.rs:106`) | No upstream equivalent (fraktor public API) | Value | Same; `StreamError` is `Clone` (`K:kernel/error/stream_error.rs:34`) |
| `Source::failed` (`source.rs:127`) | `Source.failed` (`P:scaladsl/Source.scala:602`) | Value | Keep value |
| `Source::from_publisher` (`source.rs:145`) | `Source.fromPublisher` (`P:scaladsl/Source.scala:287`) | External resource | Use the same publisher; the publisher decides how a second subscription behaves, matching upstream |
| `Sink::from_subscriber` (`K:kernel/dsl/sink.rs:62`) | `Sink.fromSubscriber` (`P:scaladsl/Sink.scala:179`) | External resource | Use the same subscriber |
| `Sink::as_publisher` (`sink.rs:45`) | `Sink.asPublisher` (`P:scaladsl/Sink.scala:307`) | Value | Unchanged; `fanout = true` already uses a separate path (`FanoutPublisherBridge`) on `main` |
| `Flow::from_function(f, mat)` (`K:kernel/dsl/flow.rs:37`) | `Flow.fromFunction(f)` (`P:scaladsl/Flow.scala:459`; value is `NotUsed`) | Function, plus fraktor-specific `mat` | `f` becomes `impl Fn(In) -> Out + Send + Sync`. Keep `mat` with `Mat: Clone` (rebuttal to U6 in Section 12 finding 5). Document as public contract: "clones the given `mat` on each materialization; pass a shared handle (such as `Arc`) if the same instance is needed, or construct per-materialization values inside `Flow::from_materializer`" |
| `RecoverSource::single`, `from_vec` (`K:kernel/operators/recover_source.rs:56,62`) | `Source.single`, `Source.apply(seq)` | Value | `T: Clone + Send + Sync` (held by stage blueprint) |
| `RecoverSource::from_iterator` (`recover_source.rs:68`) | `Source.fromIterator(f: () => Iterator)` (`P:scaladsl/Source.scala:300`) | **Factory** | **Move to a factory and make it a source blueprint**: a reusable source usable as both the main source and a recovery source (prototype `IterSource`), wrapping `impl Fn() -> I + Send + Sync + 'static`. The recovery function (`RecoverWithStage`) returns this source blueprint instead of `RecoverSource`, and the recovery stage rematerializes it on every switch. Keep `RecoverSource` internal to the recovery stage (under Version 3, `RecoverSource` could not be used as the main source: prototype `compile_fail` doctest; under Version 4 it can: positive doctest and `v4_same_blueprint_runs_again_independently`) |
| `RecoverSource::from_graph` (`recover_source.rs:81`) | Composed blueprint (`T:scaladsl/FlowRecoverWithSpec.scala:370-372`) | Blueprint | **Move to a factory**: `impl Fn() -> I + Send + Sync + 'static`. Called when recovery is decided |
| `RecoverSource::empty`, `failed`, `failing_materialization` (`recover_source.rs:50,74,87`) | `Source.empty`, `Source.failed` (`P:scaladsl/Source.scala:580,602`) | Value | Keep value |
| `ByteStringParserStage::new(initial)` (`K:kernel/io/byte_string_parser_stage.rs:48`) | Per-logic `startWith(step)` (`P:impl/io/ByteStringParser.scala:37-43`) | Step created per logic | **Move to a factory**: `impl Fn() -> P + Send + Sync + 'static`. Do not add `P: Clone` |
| `ExpandStage::extrapolate(..., initial)` (`K:kernel/operators/expand_stage.rs:99`) | `extrapolate(extrapolator, initial)` (`P:scaladsl/Flow.scala:2586`) | Function and value | `initial` requires `T: Clone + Send + Sync` |
| `FileIO::from_path`, `from_path_with`, `to_path`, `to_path_with` (`S:dsl/file_io.rs:47,56,64,72`) | `FileIO.fromPath`, `toPath` (`P:scaladsl/FileIO.scala:47,66,88,113`) | Value (path) | Keep value. Share the opener and open the file in `pre_start` per materialization. Value created per materialization |
| `GraphVecSource::new` (`TK:src/testkit/graph_vec_source.rs:36`) | `Source.apply(seq)` | Value | `T: Clone + Send + Sync` |
| `LinearStreamProbe::from_elements(elements, operators)` (`TK:src/testkit/linear_stream_probe.rs:151`) | Test helper (one materialization) | Value | `elements` stays a value because it is input for one materialization; `operators` becomes `Vec<Arc<dyn FlowStage>>` |

`Source::from_iter` and `Source::from_iterator` do not exist on `main`.

### 5.3 User functions held by stages (`FnMut` to `Fn`)

Upstream passes the same function object to every materialization (Section 2). Fraktor shares it via `Arc<dyn Fn(...) + Send + Sync>`. Cloning `FnMut + Clone` splits captured state and changes observable behavior, so it is rejected. On `main`, `Partition` (`K:kernel/graph_ops/partition.rs:54,62`) and `TraversalBuilder` (`K:kernel/traversal/traversal_builder.rs:63,89,177,187`) already follow this pattern. There are 86 lines of `impl FnMut` / `dyn FnMut` in production `src` on `main`; the table below lists all public entry points.

| fraktor entry point (`file:line`) | Upstream entry point (`file:line`) |
|---|---|
| `MapStage::new`, `try_new` (`K:kernel/operators/map_stage.rs:47,53`) | `map(f)` (`P:scaladsl/Flow.scala:1095`) |
| `Flow::wire_tap_foreach`, `Source::wire_tap_foreach` (`K:kernel/dsl/flow.rs`, `K:kernel/dsl/source.rs`) | `wireTap(f)` (`P:scaladsl/Flow.scala:1139`) |
| `DoOnFirstStage::new`, `try_new` (`do_on_first_stage.rs:46,52`) | `doOnFirst(f)` (`P:scaladsl/Flow.scala:1614`) |
| `DoOnCancelStage::new` (`do_on_cancel_stage.rs:45`) | `doOnCancel(f)` (`P:scaladsl/Flow.scala:1634`) |
| `MapErrorStage::new` (`map_error_stage.rs:44`) | `mapError(pf)` (`P:scaladsl/Flow.scala:1079`) |
| `RecoverStage::new` (`recover_stage.rs:43`) | `recover(pf)` (`P:scaladsl/Flow.scala:902`) |
| `RecoverWithStage::new`, `with_retries` (`recover_with_stage.rs:46,54`) | `recoverWith`, `recoverWithRetries` (`P:scaladsl/Flow.scala:925,953`) |
| `OnErrorCompleteStage::matching` (`on_error_complete_stage.rs:48`) | `onErrorComplete(pf)` (`P:scaladsl/Flow.scala:992`) |
| `ExpandStage::new`, `try_new`, `extrapolate`, `try_extrapolate` (`expand_stage.rs:56,69,99,111`) | `expand`, `extrapolate` (`P:scaladsl/Flow.scala:2555,2586`) |
| `BatchStage::new`, `weighted`, `conflate_with_seed`, `try_new`, `try_weighted`, `try_conflate_with_seed`, `conflate`, `try_conflate` (`batch_stage.rs:70,80,98,107,121,142,163,169`) | `batch`, `batchWeighted`, `conflateWithSeed`, `conflate` (`P:scaladsl/Flow.scala:2485,2518,2428,2458`) |
| `f` in `ForeachSink::new` (`foreach_sink.rs:35`) | `Sink.foreach(f)` (`P:scaladsl/Sink.scala:343`) |
| `compute_frame_size` in `LengthFieldFramingStage` (`K:kernel/framing/length_field_framing_stage.rs:75`), `Framing::length_field_with_compute_frame_size` (`S:dsl/framing.rs:54`) | `Framing.lengthField(..., computeFrameSize)` (`P:scaladsl/Framing.scala:98`) |
| `cost_calculation` in `ThrottleStage::new` (`K:async_time/throttle_stage.rs:150`) | `throttle(cost, per, costCalculation)` (`P:scaladsl/Flow.scala:3085`) |
| `inject` in `KeepAliveStage::new` (`K:async_time/keep_alive_stage.rs:133`) | `keepAlive(maxIdle, injectedElem: () => U)` (`P:scaladsl/Flow.scala:2976`). **Factory**, called on each injection (`P:impl/Timers.scala:295`) |
| `decide_retry` in `RetryFlow` (`K:async_time/retry_flow.rs:47,100`, `retry_flow_coordinator.rs:232`) | `decideRetry` (`P:scaladsl/RetryFlow.scala:56,95`) |
| `FlowWithContext` methods: `as_source_with_context`, `as_flow_with_context`, `from_tuple_function`, `map`, `try_map`, `map_context`, `filter`, `filter_not`, `collect`, `collect_while`, `collect_first`, `map_concat`, `take_while`, `take_until`, `drop_while`, `drop_repeated_with`, `limit_weighted`, `map_error`, `unsafe_data_via`, `unsafe_optional_data_via` (`K:async_time/flow_with_context.rs:323,344,364,379,386,398,407,413,419,432,444,457,502,517,531,545,577,592,599,609`) | `Source.asSourceWithContext` (`P:scaladsl/Source.scala:268`), `Flow.asFlowWithContext` (`P:scaladsl/Flow.scala:414-419`), `FlowWithContextOps` (`map`, `mapError`, `collect`, `filter`, `filterNot`, `takeWhile`, `dropWhile`, `mapConcat`, `P:scaladsl/FlowWithContextOps.scala:134,153,203-206,215,225,262,289,437,445-446`), `FlowWithContext.fromTuples` (`P:scaladsl/FlowWithContext.scala:37,64-77`) |

Functions added by streams landing before freeze (#2499 `GraphFlow::from_fn`, 6B-2 mapAsync functions, 7B-1 `SplitStage` / `GroupByStage` predicates and keys, 4D stages) follow the same shape and will be collected by the recount script in Section 8.3 at the start of the freeze.

Unchanged: `GraphInterpreter::set_push_instrumentation_hook` (`K:kernel/interpreter/graph_interpreter.rs:99`) attaches to a single materialized interpreter. `SupervisionDecider` (`K:kernel/supervision/supervision_decider.rs:34,60-61`) is already `Fn + Send + Sync`.

### 5.4 Factory call timing and count

Version 1's rule "factories are called once per materialization" (`factoryOncePerRun`) excluded valid upstream behaviors (recreating on `Restart`, 0 calls on an unstarted logic) and is discarded. Instead, specify the trigger per entry point, and express in Quint that "calls equal the number of triggers for that materialization and are never caused by triggers of other materializations" (`blueprint_reuse_factories.qnt` in Section 9.1).

| Factory | Trigger (upstream) | Failure handling | Current fraktor and fix |
|---|---|---|---|
| `from_materializer` (`Source`, `Flow`, `Sink`) | Once during materialization (`P:impl/SetupStage.scala:115-117` uses `preStart`) | Fails only that materialization (`K:kernel/dsl/source.rs:176-182`, `sink.rs:98-102`) | Once inside materialization closure; unchanged |
| `fromInputStream`, `fromOutputStream`, `FileIO` | Once in `preStart` (`P:impl/io/InputStreamSource.scala:61-63`, `OutputStreamGraphStage.scala:49-51`); 0 times if never started | Completes the value future with failure | Once in `pre_start` (`K:kernel/io/input_stream_source_stage.rs:147-176`, `output_stream_sink_stage.rs:127-157`); move value creation to materialization |
| `RecoverSource::from_iterator`, `from_graph` | Once on each switch when recovery is decided (`P:impl/fusing/Ops.scala:2373-2412`) | Handle factory panics the same as recovery function panics. Current `RecoverWithStage` catches the recovery function and iterator `next()` (`K:kernel/operators/recover_with_stage.rs:86-132,143-153,194-217`); place the factory call inside the same catch block and restore the extracted core before failing | Currently holds an iterator by value; change to a factory |
| `inject` in `keepAlive` | On each injection (`P:impl/Timers.scala:295`) | Same as a user function exception | Currently `FnMut` per injection; change to `Fn` |
| Initial step of `ByteStringParserStage` | When creating logic (`P:impl/io/ByteStringParser.scala:37-43`) | Logic creation failure | Currently a blueprint value; change to a factory |
| Compressor (#2490) | When creating logic (`P:impl/io/compression/CompressionUtils.scala:31-37`, `P:scaladsl/Compression.scala:187-189`) | Logic creation failure | Currently `FnOnce` (`1735215d6 K:kernel/compression/compressor_stage.rs:33-49`); change to `Fn` with same timing |
| zstd decompression context (#2490) | Create a per-materialization context and close it on stop (comment in `P:impl/io/compression/ZstdDecompressor.scala:50-53`) | Logic creation failure | Blueprint currently holds `context: Box<dyn ZstdDecompressContextPort>` by value (`1735215d6 K:kernel/compression/zstd_decompressor_stage.rs:35-38`); change to hold a context factory and create on logic creation |
| `ByteStringParserStage::from_factory` (#2490) | When creating logic (`P:impl/io/ByteStringParser.scala:37-43`) | Logic creation failure | Currently `FnOnce` (`1735215d6 K:kernel/io/byte_string_parser_stage.rs:56`); unify with `new` and keep only the `Fn` factory |
| General `Source.fromIterator` | First pull and `Restart` (`P:impl/fusing/IteratorSource.scala:44-50,60-66,74-78`) | Recreate on `Restart` | Not on `main`; follow this trigger when added |

## 6. Splitting configuration vs. materialization state for streams landing before freeze

The 4 held stages and other streams expected to land before freeze. Commit SHAs are those read during review and continue to advance; recount at the start of the freeze.

| Workstream | Reviewed SHA | Kept in blueprint | Created per materialization (fix) | Upstream |
|---|---|---|---|---|
| Outgoing TCP (`thornyhead-2`) | `d2342ce30` | `TcpOutgoingConnection` (destination and config, `S:dsl/tcp_outgoing_connection.rs:22-44`) | Connection attempt, result future, stop guard. Currently `materialize(&self)` returns a `TcpConnectionStage` holding the guard and result (`K:kernel/io/tcp_connection_stage.rs:31-80`, `tcp_stage_guard.rs:19-26`), and `create_logic` moves the guard into `post_stop`. Make the outgoing blueprint itself a `FlowStage` (`type Mat` carries the result future and I/O driver handle) and create the attempt, future, and guard in `create_logic_and_materialized_value(&self, ...)`. Start connecting in `pre_start` (upstream `preStart` sends `Connect`, `P:impl/io/TcpStages.scala:291-305`), so stage creation or dropping an unstarted logic does not connect (prototype: `v3_outgoing_connection_connects_only_when_started`). Move the I/O operations currently returned by `driver()` (`K:kernel/io/tcp_connection_stage.rs:52-80`, test helper `crates/stream/bundle/tests/support/flow_probe.rs:89-128`) into the materialized value. Remove `TcpConnectionStage` from public stages | `P:impl/io/TcpStages.scala:564,579-583`, `T:io/TcpSpec.scala:431-468,677-690` |
| Incoming TCP | `d2342ce30` | Accepted connection (`S:dsl/tcp_incoming_connection.rs:23-47`) | Can be materialized only once. Atomically claim the ownership flag during stage creation; if already claimed, `create_logic_and_materialized_value` returns `Err`. Materialization itself fails and neither a second logic nor value escapes to the caller (matching upstream). The first stream remains usable afterward. Any logic and values created before a mid-materialization failure are dropped inside `materialize` (prototype: `v3_incoming_connection_second_materialization_fails_at_once`, `v3_failed_materialization_releases_what_it_made`) | `P:impl/io/TcpStages.scala:526,544-545` |
| KillSwitch (`turbot-2`, 8B) | `25cee69c6` | Single: none. Shared: `SharedKillSwitch` | Single: currently `KillSwitches::single()` creates the blueprint and switch as a pair (`K:kernel/flow_control/kill_switches.rs:29-41`). Create the switch per materialization as `type Mat = UniqueKillSwitch`. Shared: the materialized value is the owning switch itself (`type Mat = SharedKillSwitch`; current candidate returns a valueless `KillSwitchFlow` for shared too, `shared_kill_switch.rs:44-49`). Share the switch and register/unregister only the listener per materialization. Register in `pre_start` and unregister in `Drop` of a guard owned by the logic (current candidate registers at logic creation and unregisters in `post_stop`, `kill_switch_flow.rs:37-40,56-78`, leaking registrations when an unstarted interpreter is dropped). If already stopped before startup, complete on startup (prototype: `v3_shared_switch_is_the_value_of_every_materialization_and_stops_all`, `v3_unstarted_or_unfinished_interpreter_leaves_no_listener`, `v3_switch_stopped_before_start_completes_at_start`, `v2_listener_registered_at_creation_leaks_when_never_started`) | `P:KillSwitch.scala:53-54,89` (single), `:257,290-299` (shared), `T:scaladsl/FlowKillSwitchSpec.scala:57-75,132-171` |
| 2 ActorRef sources (`pearlfish-2`, 9B-1) | `29b539890` | Matcher and destination config | Function ref or eager stage actor, buffer, callback, returned `ActorRef`. Register with `cx.env`'s supervisor during stage creation and return the registered `ActorRef` as the materialized value (upstream also registers via the eager materializer at materialization time). Do not store a supervisor in the blueprint. Return current construction errors (`K:kernel/actor_interop/actor_ref_backpressure_source.rs:82-110`) as `Err` from stage creation (`actor_ref_source.rs:33-41,81-122`). Prototype: `v4_source_registers_in_the_supervisor_of_each_materialization`, `v4_registration_failure_fails_the_materialization_itself` | `P:impl/ActorRefSource.scala:47`, `P:impl/ActorRefBackpressureSource.scala:44` |
| 2 ActorRef sinks (`pearlfish-2`, 9B-1) | `29b539890` | Destination, message, user function | Completion-notified flag, ack, buffer, stage actor. Currently moves a `core` stored in the blueprint (`K:kernel/actor_interop/actor_ref_sink.rs:46-48,85-99`, `plain_sink_core.rs:28-38`, `actor_ref_backpressure_sink.rs:43-47,90-114,127-139`, `backpressure_sink_core.rs:29-72`) into logic. Separate config from `core` and construct `core` on logic creation | `P:impl/ActorRefSinkStage.scala:39-54`, `P:impl/ActorRefBackpressureSinkStage.scala:29,41-75` |
| Split and GroupBy (`wolfeel-2`, 7B-1) | `61c2164ae` | Predicate, key function, supervision (do not store stage ID or `AsyncCallbackQueue` in blueprint; obtain from `cx.env`'s async input binding) | `snapshot` (currently stored in blueprint and shared via `observer()`, `K:substreams/split_stage.rs:33-65,75-92`, `group_by_stage.rs:36-41,71-83,94-98`). Change to return observation as materialized value. Make `SubFlow`'s `SplitterFn` (`sub_flow.rs:30-60`) `Fn` and create a fresh `snapshot` per logic. Change the 3 custom `create_logic(self, ...)` methods to `&self`. `FlattenMergeStage` and `PrefixAndTailStage` also construct `snapshot` in their constructors and share via `observer()`, `SubFlowMerge::observer` delegates to the former, and `create_logics(self, ...)` consumes splitter and flattener (`61c2164ae K:substreams/flatten_merge_stage.rs:33-39,98-119`, `prefix_and_tail_stage.rs:29-60`, `sub_flow_merge.rs:23-53`). Return observation as materialized values on all of them and change `create_logics` to `&self` (prototype: `v2_observer_in_blueprint_is_shared_by_runs`, `v3_observer_is_a_value_of_each_run`; because 7B-1 stages are unmerged, verified with prototype stages of the same shape) | `P:impl/fusing/StreamOfStreams.scala:385-395` (`GroupBy`), `:599-609` (`Split`); both hold per-logic state |
| mapAsync (`steelhead-2`, 6B-2) | `b8257167f` | User function, parallelism, supervision, logging | `MapAsyncStatus` (currently created in blueprint, `K:async_map/map_async_stage.rs:314-345,374-401`, `map_async_unordered_stage.rs:287-318,347-375`). Return observation as materialized value. User function becomes `Fn + Send + Sync`. Logic owns callback and queue so they cannot reach other materializations. Verify the split between dequeue and execution after `AsyncCallback` unification (Section 11.2, U11) | `P:impl/fusing/Ops.scala:1355` (`MapAsync`), `:1503` (`MapAsyncUnordered`); per-logic buffer |
| 5B-2 (#2499) | `8e0fe18dd` | Section 4.2 | Section 4.2 (replace with `PartialGraph` and value operations) | Section 2 |
| 10B-2 (#2490; entered merge queue 12/12 02:21 JST) | `1735215d6` | Compressor factory, zstd decompression config and context factory | Compressor, zstd decompression context (Section 5.4). Adds 2 stages (`CompressorStage`, `ZstdDecompressorStage`) and 1 entry point (`ByteStringParserStage::from_factory`) (comment on #2504: https://github.com/fraktor-io/fraktor-rs/issues/2504#issuecomment-7628825800). Not yet checked whether compression tests recreate blueprints to hide differences; check during the start-of-freeze recount whether any should be added to the 11 items in Section 7.1 | `P:impl/io/compression/CompressionUtils.scala:31-37`, `P:scaladsl/Compression.scala:187-189`, `P:impl/io/compression/ZstdDecompressor.scala:50-53` |
| 4D (`seabiscuit-2`) | `188295b04` | Counts, separator value, user functions | Logic state. `IntersperseStage` separator requires `T: Clone + Send + Sync` (`K:kernel/operators/intersperse_stage.rs:34-51,90-95`) | Each operator's `createLogic` |

Counts (production and test impls/builders, counted with the same criteria against each workstream's SHA in Version 1): 6B-2: 2, 7B-1: 3, 8B: 4 (1 prod), 9B-1: 6 (2 prod), 5B-2: 6 (4 prod), 10B-2: 2, 4D: 11 (10 prod), TCP: 1. Expected totals at Stage 2: roughly 70 production and 20 test.

## 7. The 11 tests hiding the difference and 8 unported tests

### 7.1 The 11 tests to restore to upstream reuse

| # | Upstream | Current fraktor test | Restored form | Required API |
|---|---|---|---|---|
| 1 | `T:scaladsl/FlowRecoverWithSpec.scala:369-379` (`oneThenBoom`, `-1`) | `TK:tests/flow_recover_with_spec.rs:292-302` | Pass one source blueprint (`one_then_boom`) to both the main source and the recovery function (`move \|_\| Some(one_then_boom.clone())`). Both main stream and recovery rematerialize the same blueprint on demand | Source blueprint usable for both main stream and recovery (Section 5.2). Prototype: `v4_one_blueprint_is_the_stream_and_its_recovery` (reads 5 elements `1`, materializing the blueprint 5+ times across main and recoveries). Version 3 prototype's `reuse_recover_infinitely_*` built main and recovery separately via an element sequence plus `MapStage` and `RecoverSource` |
| 2 | Same `:382-391` (`-10`) | Same `:304-310` | Same | Same |
| 3 | `T:scaladsl/FlowSupervisionSpec.scala:32,40-52` (`failingMap`) | `TK:tests/flow_supervision_spec.rs:35-37,46,51,57` | Use one `MapStage` across 3 tests via `failing_map.clone().with_attributes(...)`. Share one value across the 3 tests using a file-level `static` `LazyLock` (rebuttal to U7 in Section 12) | `MapStage: Clone`, `&self` stage creation. Prototype: `reuse_stop_and_complete_stream_with_failure_by_default`, `reuse_support_resume`, `reuse_support_restart` |
| 4 | `T:scaladsl/FlowThrottleSpec.scala:73-79` (`sharedThrottle`) | `TK:tests/flow_throttle_spec.rs:148-156` | Use one `ThrottleStage` twice in each of 2 streams | `ThrottleStage: Clone`, `build_stage_logic(&self)`. Prototype: `reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams` |
| 5 | `T:scaladsl/FramingSpec.scala:84,109,221,266,346` (`rechunk`) | `crates/stream/bundle/tests/framing_spec.rs:67,170,244,291,350` | Use one `Arc<dyn FlowStage>` in each test. `BidiFlow.fromFlowsMat(rechunk, rechunk)` at `:366` can use the same value after #2499 | `&self` on `FlowStage`, shared handle. Prototype: `work_with_various_delimiters_and_test_sequences` and 4 others |
| 6 | `T:scaladsl/GraphBalanceSpec.scala:144-160` (`sink` 5 times) | `TK:tests/graph_balance_spec.rs:136-157` | Embed one `StageRef<GraphSeqSink<_>>` 5 times with `add_mat`, `combine` the 5 values, and receive them from `ClosedGraph::materialize` | Section 4.2 (`add_mat`, `Mat`, `ClosedGraph`), `GraphSeqSink` value. Prototype: `reuse_work_with_5_way_balance` |
| 7 | Same `:164-180` (`outputs` 3 times) | Same `:136-149,160-166` | Same (3 times) | Same. Prototype: `reuse_balance_between_all_three_outputs` |
| 8 | `T:scaladsl/GraphBroadcastSpec.scala:81-100` (`headSink` 5 times) | `TK:tests/graph_broadcast_spec.rs:104-127` | Same (5 times) | Same. Prototype: `reuse_work_with_n_way_broadcast` |
| 9 | `T:scaladsl/RetryFlowSpec.scala:35,150,174,221,241` (`failEvenValuesFlow`) | `TK:tests/retry_flow_spec.rs:102-104,200` and others | Use one `FlowWithContext` across 4 tests | `FlowWithContext: Clone`, `build_stage_logic(&self)`. Prototype: `retry_flow_with_backoff_and_context_should_send_elements_through` and 4 others |
| 10 | Same `:41,165,259` (`failAllValuesFlow`) | Same `:106-108` and others | Same (2 tests) | Same. Prototype: `retry_flow_with_backoff_and_context_should_send_failures_through_after_retrying`, `aborting_should_propagate_error_from_upstream` |
| 11 | `T:scaladsl/GraphMatValueSpec.scala:276-293` (same `Source.fromGraph` passed to `runWith` twice; reads 1 and 2 from `b.materializedValue` outlet) | `crates/stream/bundle/tests/graph_mat_value_spec.rs:52-67` (materializes Traversal directly twice and reads only the value) | **Not restored in this PR; deferred to #2516 (Q1, Option B).** In this PR, do not count the L282 case as ported in `ledger/nodes.yaml`, and cite #2516 as the reason | #2516 (`Mat` type parameter on `Source`, `materializedValue`, `Source::from_graph`, `Sink::head`) |

All 10 items were written in this exact form in the prototype and passed (`proto.md` Section 4; the remaining cases copied from the original test files also passed).

Version 1's substitute proposal for item 11 (reading only the `RunnableGraph` value twice) does not read elements from the outlet, so it would still pass even if the outlet emitted a stale value (review finding 2). That proposal is discarded. The current low-level test has the same blind spot.

### 7.2 Handling of 8 unported tests

| Upstream (`file:line`) | Ledger | Handling |
|---|---|---|
| `T:scaladsl/GraphMatValueSpec.scala:33` (`foldSink` 5 times) | `red` (2/17) | Requires `GraphDSL.createGraph` and `b.materializedValue`. Because Q1 selected Option B, do not port in this PR. Port with blueprint reuse in the issue porting the rest of `GraphMatValueSpec` after #2516 lands |
| Same `:77` (`foldFeedbackSource`) | Same | Same |
| Same `:96` (`compositeSource1`; `:95-119` verifies combine runs per embedding) | Same | Same |
| `T:FusingSpec.scala:40,45,419` | `red` (4/24) | Requires `flatMapMerge` and `async` islands; after 7B-1. Record "port with blueprint reuse" in the acceptance criteria of the remaining `FusingSpec` issue |
| `T:impl/fusing/ActorGraphInterpreterSpec.scala:149` (`identityBidiF` via 3x `atop`) | `red` (3/13) | Portable after fixing #2499 `BidiFlow` to use value operations. Include in this PR |
| Same `:205` (`takeAll` twice via `createGraph`) | Same | Portable using the same API as Section 7.1 items 6 to 8. Include in this PR |
| (Reference) `T:scaladsl/SourceSpec.scala:111,314,315` | `unported` | Port with blueprint reuse in the `SourceSpec` porting issue |

There is currently no blueprint-reuse entry in `docs/pekko-differences/`. For item 11 (L282), this PR stops counting the case as ported in `ledger/nodes.yaml` and links #2516 in `tests_not_counted` (rather than hiding the difference as green).

## 8. Single-wave migration plan

### 8.1 Policy

Do not create any transition period with backward-compatibility aliases, re-exports, or legacy `FnOnce` entry points. Migrate all callers and delete the old entry points in the PR introducing the new APIs.

### 8.2 Freeze and commit sequence

1. Wait for the 4 held stages (6B-2, 7B-1, 8B, 9B-1) plus #2499, #2490, 4D, and TCP to land on `main`.
2. Once the last one lands, the operations maintainer pauses opening new stream PRs (start of freeze). Bug fixes are never paused, per standard policy. If a stream bug fix lands during the freeze, rebase this PR onto it and migrate any new entry points in that fix as well.
3. At the start of the freeze, run the recount script in Section 8.3. Record any count differences from this document in the PR body.
4. Stack commits in a single PR in the following order. After every commit, keep `cargo check --all-targets` (including `examples/`) and `cargo test --doc` green for all modified crates and their dependents (`--all-targets` does not cover doctests). Migrate each type, its implementations, and its direct callers in testkit, tests, and examples in the same commit. In the commit that changes stage traits to `&self + Sync`, migrate the user-function fields (`Box<dyn FnMut + Send>`) held by those stages in the same commit.
   1. Unified single signature for the 4 stage traits (inherited attributes and `Result`, together with #2517), `StageRef`, `StageNode`, `PartialGraph`, `GraphDsl` `Mat` / value operations, and `ClosedGraph`. Migrate all implementations plus tests, testkit, and examples calling `GraphDsl::build`, `LinearStreamProbe`, and `GraphSeqSink` in the same commit. Value-bearing stages (the 5 stages in Section 4.3 plus single KillSwitch, outgoing TCP, Split, GroupBy, and mapAsync in Section 6) are also migrated here.
   2. Replace #2499 `GraphFragment`, `GraphFlow`, and `BidiFlow` with `PartialGraph` and value operations, add the typed facade, and migrate callers.
   3. Change the 4 DSL types to `Arc<dyn Fn>` and `Clone`. Migrate the 15 entry points from Section 5.1 and their callers.
   4. Change stage user functions to `Fn + Send + Sync` (Section 5.3), apply value-entry bounds (Section 5.2), and update factory entry points and timing (Section 5.4). Migrate callers in the same commit.
   5. Restore the 10 tests (Section 7.1 items 1 to 10). Stop counting L282 as ported in `ledger/nodes.yaml` and link #2516 (Section 11.1).
   6. Add Quint specs, MBT replays, and negative controls (Section 9).
5. Run `bash scripts/check_pr.sh` once and open the PR. Lift the freeze once the PR lands on `main`.

The freeze duration is an unmeasured estimate (around 2 days). Revisit it after the start-of-freeze recount.

### 8.3 Recount script to run at the start of the freeze

```sh
# FnOnce (production src; classify blueprint vs. in-materialization per Section 5.1; 58 lines on main)
git grep -nE "impl FnOnce|dyn FnOnce" -- 'crates/stream/*/src/**' ':!*_test.rs'
# Implementations of the 4 stage traits (35 production, 14 test on main)
git grep -cE "impl(<[^>]*>)? +(GraphStage|FlowStage|SinkStage|SourceStage) +for" -- 'crates/stream/*/src/**' ':!*_test.rs'
git grep -cE "impl(<[^>]*>)? +(GraphStage|FlowStage|SinkStage|SourceStage) +for" -- 'crates/stream/*/tests/**' 'crates/stream/*/src/**/*_test.rs'
# Builders consuming self: multiline (9 on main) and single-line (40 on main: 35 trait impls, 4 trait defs, 1 at flow_with_context.rs:631)
git grep -nE -A1 "fn (build_stage_logic|build_segment|create_logic)\($" -- 'crates/stream/*/src/**' ':!*_test.rs' | grep -E -- "-[0-9]+-\s+(mut )?self,"
git grep -nE "fn (build_stage_logic|build_segment|create_logic)\((mut )?self[,:]" -- 'crates/stream/*/src/**' ':!*_test.rs'
# Stages creating values or observation state inside blueprints (on main: 4 io_result + ForeachSink/OnCompleteSink callback)
git grep -nE "IoResultFuture::new\(\)|CompletionCallback::new|Status::new\(\)|Snapshot::default\(\)|TerminationSignal::new\(\)" -- 'crates/stream/*/src/**' ':!*_test.rs'
# User FnMut held by stages (86 lines on main)
git grep -nE "impl FnMut|dyn FnMut" -- 'crates/stream/*/src/**' ':!*_test.rs'
# Blueprints holding state by value (inspect Box<dyn ...> fields manually)
git grep -nE "^  [a-z_]+: Box<dyn " -- 'crates/stream/*/src/**' ':!*_test.rs'
# Embedding-time value creation (FnOnce combine/map)
git grep -nE "combine: impl FnOnce|map: impl FnOnce" -- 'crates/stream/*/src/**'
# Alternate stage creation names (7B-1 create_logic<T> and create_logics)
git grep -nE "fn create_logics?(<[^>]*>)?\(" -- 'crates/stream/*/src/**' ':!*_test.rs'
# Unparenthesized `or` on RHS of Quint assignments (Section 9.2 item 1)
git grep -nE "' = [^(]* or " -- 'crates/stream/*/specs/*.qnt'
# Call sites in examples and doctests
git grep -nE "Flow::from_function|GraphDsl::new|create_logic|io_result\(" -- examples 'crates/stream/*/src/**'
```

### 8.4 Estimated touched files

| Category | Count | Basis |
|---|---|---|
| Stream Rust files on `main` | 156 | Counted via `git grep` for the APIs, types, and call sites in Sections 4 and 5 (near upper bound) |
| Files added by workstreams landing before freeze containing the same APIs | 95 (not on `main`) | Same regex applied to each workstream's SHA (113 unique across all workstreams) |
| `examples/` | 1+ | `examples/examples/stream/classic/stream_quickstart_sample.rs:111-118` and others |
| Rust total | ~250 | Near upper bound |
| Specs and MBT | ~20 | 3 specs (`blueprint_reuse_values.qnt`, `blueprint_reuse_runs.qnt`, `blueprint_reuse_factories.qnt`) plus per-spec MBT test, 2 traces, 2 `mbt-replays` registrations, fixture script, and `quint-verify/` registrations. `blueprint_reuse_callbacks.qnt` follows U11 |
| Ledgers and tables | 3 to 4 | `specs/requirements/blueprint_reuse/links.yaml`, `docs/verification/public-api-coverage.tsv` and `public-api-evidence.json`, `ledger/nodes.yaml` (re-linking the 10 restored tests and uncounting L282 with #2516) |

## 9. Quint, 1:1 MBT, and negative controls

### 9.1 Spec ownership and partitioning

Existing specs cover behavior within a single materialization; no existing spec covers isolation across materializations (`traversal_builder.qnt:14-16` leaves user closure bodies out of scope). Write new specs grounded in the upstream table in Section 2.

In the prototype, modeling value operations in a single spec (2 materializations interleaving 6 operation steps) took 1,236 seconds in Apalache for the valid variant (`proto.md` Section 6; CI budget is 48 seconds per spec) due to the interleaving of 2 runs x 6 steps. Therefore, partition the spec into focused modules per invariant. Value-operation properties split cleanly into single-run properties (single consumption and discarded-branch execution) and two-run interleaving properties (cross-run isolation).

| Spec (module) | State | Invariants | Negative controls (`MODE`) |
|---|---|---|---|
| `consumeOnce` (1 materialization, 6 steps) | `pc`, per-slot occupancy flag | `consumedOnce` (each value is extracted once; never read from an empty slot), `releasedAtEnd` (no values remain at the end) | `MODE 1`: cloned expression where combine extracts `s2` twice |
| `branchRuns` (1 materialization, 6 steps) | `pc`, whether transform ran, whether later stage observed transform result | `discardedBranchRuns` (transform on discarded branch ran and a later-created stage observed its result) | `MODE 3`: Version 2 root-only evaluation skipping transform and discard |
| `runIsolation` (2 interleaved materializations, 2 steps) | Per-run `pc`, root, registered env; per-slot owner and birth ID | `noCrossRun` (never reads another run's value), `distinctRoots` (2 finished runs produce distinct values), `registeredInOwnEnv` (registers only in its own materialization env; added in Version 4) | `MODE 2`: value slots shared across runs. `MODE 4`: env fixed in blueprint (added in Version 4) |

In Stage 1, all 3 modules were placed in one file and verified with Apalache (`proto-src/specs/blueprint_reuse_split.qnt`, via `heavy-queue-quint-verify` on the remote host, quint 0.35.0, Apalache 0.62.4, `--max-steps=8`). In Version 4, `registeredInOwnEnv` and `MODE 4` were added to `runIsolation` and all 7 checks were rerun:

| Module | Checked invariant | Result | Apalache time (wall) |
|---|---|---|---|
| `consumeOnceOk` | `invariant` | `[ok]` No violation found | 3.7 s (23 s) |
| `consumeOnceClonedExpr` | `invariant` | `[violation]`, step 6 | 3.7 s (12 s) |
| `branchRunsOk` | `invariant` | `[ok]` | 3.2 s (14 s) |
| `branchRunsRootOnly` | `invariant` | `[violation]`, step 6 | 3.2 s (13 s) |
| `runIsolationOk` | `invariant` (includes `registeredInOwnEnv`) | `[ok]` | 3.7 s (22 s) |
| `runIsolationSharedSlots` | `invariant` | `[violation]`, step 3 | 3.7 s (13 s) |
| `runIsolationFixedEnv` | `registeredInOwnEnv` | `[violation]`, step 1 (`noCrossRun` alone is `[ok]` in `quint run`; violates only the targeted invariant) | 3.5 s (18 s) |

All checks fit well within the 48-second budget. In Stage 2, place these 3 modules in `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` and re-measure at full step depth in `quint-verify/`.

Add specs for the other observations using the same partitioning strategy, keeping each spec within 48 seconds (splitting further by observation group if needed):

| Spec | Observations | Upstream basis |
|---|---|---|
| `blueprint_reuse_runs.qnt` | Per-embedding and per-materialization stage state (tokens) and outputs; cancellation/failure of one run does not propagate to another; shared user function (sequence of counts); shared KillSwitch sharing and listener unregistration (dropped unstarted or without `finish`) | `T:scaladsl/FlowThrottleSpec.scala:73-79`, `T:scaladsl/GraphMatValueSpec.scala:277-279`, `P:KillSwitch.scala:257-317` |
| `blueprint_reuse_factories.qnt` | Factory calls and triggers (Section 5.4): I/O in `pre_start`, recovery source on switch, 0 calls for unstarted logic, 2nd incoming TCP materialization fails | `P:impl/io/InputStreamSource.scala:61-63`, `P:impl/fusing/Ops.scala:2373-2412`, `P:impl/io/TcpStages.scala:544-545` |
| `blueprint_reuse_callbacks.qnt` | Split between async callback queueing, dequeue, and execution; feedback after stop; dropping unexecuted callbacks; reentrancy (Section 11.2, U11: write after 6B-2 `AsyncCallback` unification) | `P:stage/GraphStage.scala:1462-1530` |

### 9.2 Quint and fixture authoring rules

Three pitfalls were encountered during prototyping. Stage 2 specs and fixtures must follow these rules and be verified in review:

1. **Parenthesize `or` on the right-hand side of assignments.** In Quint, `x' = a or b` parses as `(x' = a) or b`, so when `a` is true it picks `x' = a` without evaluating `b`. The initial prototype spec missed the shared-state mutant because of this and returned a false `[ok]` in `quint run`. Always write `x' = (a or b)`. In the Stage 2 PR, verify that no `.qnt` file matches `' = [^(]* or `.
2. **Include a stuttering transition after completion.** Once all materializations finish their steps, no transition is enabled. If `--max-steps` exceeds that depth, Apalache reports deadlock as `[violation]` (the initial prototype spec reported deadlock after running 28 minutes on the valid variant). Include a no-op `finished` transition in `step`.
3. **Fixtures detecting cloned functions must capture the counter by value.** Rust 2021 closures perform disjoint field capture. Writing `counter.0.fetch_add(...)` captures only the inner `Arc`, so cloning the closure still shares the count and hides the mutant (as happened in the first prototype test). Define a type whose `Clone` starts a new counter and capture it as a whole via a method call (`counter.next()`) (prototype: `mutant_copied_user_function_restarts_the_count`). Capturing a bare `Arc<AtomicUsize>` cannot distinguish the cloned mutant (prototype: `mutant_with_plain_arc_capture_is_not_visible`).

In addition, verify not only `[ok]` on the valid variant, but also `[violation]` on the intended invariant for every negative control (read Apalache's verdict line; do not rely solely on exit code 0).

### 9.3 1:1 MBT

Write one MBT (fixture replay) per spec. Each replay exercises public APIs and the real materialization path, failing with the first divergent step and value. The prototype tests verified which public paths expose each observation:

| Spec | Public path | Observed values | Prototype tests exercising the same path |
|---|---|---|---|
| `blueprint_reuse_values` | `GraphDsl::add_mat`, `map`, `combine`, `discard`, `add_partial`, `build`, `ClosedGraph::materialize` | Value identity, discarded-branch transform count, value seen by later stage, rejection of foreign-builder value | `v3_nested_partial_embedded_twice_has_its_own_values`, `v3_discarded_transform_runs_before_later_stages_are_created`, `v3_value_from_another_builder_is_rejected` |
| `blueprint_reuse_runs` | Two streams reusing one `ThrottleStage` twice via `AsyncTimeChain` (with `StageTimerRegistry`), two streams sharing one `MapStage`, two streams sharing a KillSwitch | Outputs and demand at the same timestamp per stream, count sequence, `listener_count` | `reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams`, `v3_shared_user_function_counts_across_runs`, `v3_shared_switch_is_the_value_of_every_materialization_and_stops_all`, `v3_unstarted_or_unfinished_interpreter_leaves_no_listener` |
| `blueprint_reuse_factories` | `InputStreamSourceStage`, `RecoverWithStage` + `RecoverSource`, incoming and outgoing TCP | Factory call count, `IoResultFuture::value()`, `Err` on second `materialize` | `v3_outgoing_connection_connects_only_when_started`, `v3_incoming_connection_second_materialization_fails_at_once` |

`AsyncTimeChain` lives in testkit and is not a dev-dependency of kernel (`crates/stream/kernel/Cargo.toml:23-27`). Place replays requiring timers in `crates/stream-testkit/bundle/tests/` and point `package` and `target` in `mbt-replays` there. Because general `Source.fromIterator` is not on `main`, do not replay factory recreation on supervision `Restart` yet; replay only recovery switching and initial startup.

### 9.4 Negative controls

| Mutant | Defect injected | Divergent observation |
|---|---|---|
| `consumeOnceClonedExpr` (spec) and cloned expression (unrepresentable in Rust types) | Extracts the same value twice | `consumedOnce` |
| `branchRunsRootOnly` (spec) and `v2_discarded_transform_never_runs` (prototype) | Evaluates from root only | `discardedBranchRuns`, value seen by later stage |
| `runIsolationSharedSlots` (spec) | Shares value slots across runs | `noCrossRun` |
| `runIsolationFixedEnv` (spec) and `v3_supervisor_fixed_in_the_blueprint_registers_in_the_wrong_place` (prototype) | Pins materialization env (supervisor) in blueprint | `registeredInOwnEnv`, target supervisor receiving registration |
| `v3_untyped_wrapper_accepts_a_stage_of_another_type` (prototype) | Caller picks types when wrapping a linear stage | Mismatched sink receives nothing (unrepresentable in Version 4 types) |
| `shared_logic_state` | Holds a single token bucket in blueprint | Second stream (or second embedding) produces no output despite demand at the same timestamp (matching `FlowThrottleSpec` comment) |
| `copied_user_fn` | Clones user function per materialization | Duplicate numbers appear in the count sequence (using the Section 9.2 item 3 capture pattern) |
| `registered_at_creation` | Registers shared KillSwitch listener at stage creation | `listener_count` stays at 1 after dropping an unstarted interpreter (prototype: `v2_listener_registered_at_creation_leaks_when_never_started`) |
| `failure_as_logic` | Returns failing logic on 2nd incoming TCP materialization | 2nd `materialize` returns `Ok` (prototype: `v2_incoming_connection_second_materialization_reports_success`) |

Each negative-control function reads the fixture and fails naming the divergent step (assuming #2290 checks are active).

### 9.5 Rust-specific checks and `Arc` lifetime

- Check (1) (in-flight / deferred callback) and check (3) (callback reentrancy) around the split between dequeue and execution will be verified after 6B-2's `AsyncCallback` unification (Section 11.2, U11). Because the current public `run_async_inputs` on the interpreter dequeues and executes in one call, select a stop point reachable through public APIs after unification.
- Check (2) (unrun `Drop`): verify dropping blueprint handles separately from dropping unstarted logic. Registering in `pre_start` and unregistering in `Drop` of a guard owned by the logic guarantees that dropping unstarted logic leaves no external registration (prototype: `v3_unstarted_or_unfinished_interpreter_leaves_no_listener`).
- Check (3) (reentrancy): reentering another materialization of the same blueprint is modeled by recreating the same blueprint from a `RecoverSource` factory (Section 4.4).
- Because blueprints enter closures via `Arc`, add `Weak::upgrade().is_none()` leak tests and `Drop` reentrancy tests.
- Shared state in production code uses `LockCell` and atomics, with user functions, `clone`, and external resource `Drop` kept outside locks (Section 4.4).

### 9.6 Items to verify during Stage 2 implementation

The prototype did not modify kernel stages and substituted prototype stages of the same shape for unmerged stages (TCP, 8B, 7B-1, 6B-2). The items below cannot be verified in the prototype and must be verified with the specified tests during Stage 2 once the pre-freeze stages land on `main`:

| Item | What to verify | Test and commit step |
|---|---|---|
| Real incoming TCP | Combine the one-shot flag with extracting the accepted socket into one operation. A 2nd materialization returns `Err` immediately, while the 1st stream remains usable. If a later stage fails during materialization, close the extracted socket. Once taken, the flag is never reset (`P:impl/io/TcpStages.scala:534-555`) | In Section 8.2 commit 4-1 (stage trait migration), add 2 tests to `thornyhead`'s `crates/stream/bundle/tests/tcp_spec.rs`: "materialize the same incoming flow twice" and "close socket when a later stage fails during materialization". Replay `incomingTwice` in `blueprint_reuse_factories` MBT through the same path |
| Real outgoing TCP | Defer `StdTcpConnect::start` (`crates/stream/adaptor-std/src/std_tcp_connect.rs:38-48`) until `pre_start`. An unstarted dropped materialization never connects and releases its future and guard. Two materializations have distinct results and drivers | In the same commit, add 2 tests to `tcp_spec.rs`: "drop without starting" and "materialize the same outgoing blueprint twice". Port the reuse cases from `T:io/TcpSpec.scala:431-468,677-690` |
| Idle shared KillSwitch | The prototype switch only checked a flag in `on_push`, so idle streams with no elements did not stop (`check-v3.md`). Stop via 8B's `AsyncCallback` notification. Park 2 streams on a silent upstream and verify `shutdown` and `abort` cancel upstream and complete/fail downstream. When registration races with stop, receive either the registered callback or the settled result. Also verify stopping between materialization and start, and verify `listener_count == 0` while an unstarted interpreter is still alive (rejecting a register-at-creation + guard-drop mutant, not just after drop) | In Section 8.2 commit 4-1, port the reuse cases from `T:scaladsl/FlowKillSwitchSpec.scala:132-171` to `turbot`'s `TK:tests/flow_kill_switch_spec.rs` and add the 4 tests above. Replay `listener_count` in `blueprint_reuse_runs` MBT |
| Quint trace replay | Replay both valid and mutant traces through the same Rust replayer, failing with the first divergent step (required by #2290). Because `runIsolation` interleaving cannot be produced by two sequential `ClosedGraph::materialize` calls, replay via a public path that materializes B while holding A's value (e.g., materializing B inside a user value transform) or via 2 barrier-synchronized threads. Keep foreign-builder value rejection out of Quint transitions and verify it via Rust type/error tests (`v3_value_from_another_builder_is_rejected`) | In Section 8.2 commit 4-6, add `blueprint_reuse_values_mbt_test.rs`, `blueprint_reuse_runs_mbt_test.rs`, `blueprint_reuse_factories_mbt_test.rs`, and positive/negative `mbt-replays` entries |
| Callback dequeue vs. execution split (checks 1 and 3) | After 6B-2's `AsyncCallback` unification, choose stop points reachable via public APIs (stopping after dequeue, stopping with pending entries) and verify post-stop feedback fails once, dropping unexecuted entries releases resources once, and callbacks never reach another materialization. Currently the public interpreter call combines dequeue and execution while `pop` is crate-internal (`766c4fe012 K:kernel/interpreter/graph_interpreter.rs:128-160`, `K:kernel/stage/async_input_queue.rs:35-46`) | U11. Once 6B-2 lands on `main`, add `blueprint_reuse_callbacks.qnt` and MBT in commit 4-6. If 6B-2 has not landed by the start of the freeze, split this item into a separate issue (consult operations maintainer) |
| Passing timer registry and async input binding via env | The prototype verified only supervisor via env. Pass `StageTimerRegistry` (9 `async_time` stages and `RetryFlowCoordinator`) and 7B-1's stage ID and `AsyncCallbackQueue` via `cx.env` as well, and verify that materializing the same blueprint twice gives distinct timers and queues | In Section 8.2 commit 4-1, add the production version of `reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams` (`TK:tests/flow_throttle_spec.rs`) and a double-materialization case in 7B-1 substream tests (U14) |

## 10. Lean 4 applicability

Decide per production module after redesign. In the Stage 2 PR body, list `file:line`, which of the 4 strict categories applies, and the substituting Quint / MBT / test coverage.

- Ownership changes (`Box<dyn FnOnce>` to `Arc<dyn Fn>`, `self` to `&self`) and trait wiring fall under Category (4) (thin delegation / type wiring without new decision logic). Targets: `K:kernel/graph_ops/stage_node.rs:26`, `K:kernel/dsl/source.rs:31`, `flow.rs:25-26`, `sink.rs:30`, `runnable_graph.rs:23`, `K:kernel/graph_ops/graph_stage.rs:38`, `K:kernel/operators/flow_stage.rs:28`, `sink_stage.rs:26`, `source_stage.rs:26`.
- Cross-materialization isolation, external registration/unregistration, dropping unstarted logic, and reentrancy fall under Category (1) (concurrency / lifetime) and are covered in Section 9.
- Token-counting logic already uses pure decision logic (`K:async_time/throttle_stage.rs:150-157` onward) and is unchanged.
- **Expected Lean target (wiring checks)**: `build_partial`'s check that open ports match exposed shape ports, and `connect`'s port existence check, are new pure decision logic. Extract them into `fraktor-stream-domain`'s `graph_ops` (next to `PortSlot` and `FreePortSearch`) and prove them in Lean (linked to the same issue as U10).
- **Expected Lean target (value-op renumbering and consumption rules)**: offsetting stage indices and value slots in `add_partial`, ensuring every value is extracted or discarded exactly once, and rejecting foreign-builder values form new pure logic. In Stage 2, extract into `fraktor-stream-domain` and prove in Lean that "even after renumbering, every slot in the operation list is created once and extracted or discarded exactly once." Link to `Lean #1707` or a new issue (U10). Quint's `consumeOnce` checks one concrete materialization, whereas Lean proves the property for all operation-list shapes.
- If new pure decision logic is written to accept or drop late callbacks, extract it for Lean as well. If 6B-2's existing `AsyncCallbackPhase` (already in domain) is reused without new logic, no new proof is needed.

In the Stage 2 commit message, record `Lean exempt: <name> (<reason>)` or `Lean #<issue>: <name>` for every `val` and `action` in the Section 9.1 specs (#1710 check).

## 11. Decisions and open items

### 11.1 Decided (Q1)

**Q1. Should item 11 (`GraphMatValueSpec.scala:276-293`, L282 case) be restored to upstream form in this PR?**

Owner ruling: Option B.

- This PR (#2504) restores the other 10 items (Section 7.1 items 1 to 10) to upstream blueprint reuse.
- Item 11 is split out to #2516. #2516 adds the APIs required to match upstream (`Mat` type parameter on `Source`, `GraphDsl::materialized_value()`, `Source::from_graph`, `Sink::head`) and then ports the L282 case in upstream form.
- In this PR, stop counting the L282 case as ported in `ledger/nodes.yaml` and record #2516 in `tests_not_counted`. Do not keep it green via the current low-level test (`crates/stream/bundle/tests/graph_mat_value_spec.rs:52-67`).
- The APIs added by #2516 layer cleanly onto Section 4.2's value operations. Keep Section 4.2's shape ready for #2516's `materialized_value()` (a materialization-time combine that feeds the graph's value into a stage, `P:scaladsl/Graph.scala:1787-1791`).

The 2 options presented for ruling (kept for the record):

| Option | Summary | Additions | Impact |
|---|---|---|---|
| A: Restore in this PR | Restore to upstream form with minimal additions | (1) Section 4.2 value operations. (2) `GraphDsl::materialized_value()` (`M: Clone`). (3) `Source<Out, Mat>`, `map_materialized_value`, `Source::empty`. (4) `Source::from_graph` (new path running a `GraphDsl` graph on the DSL materializer). (5) `Sink::head` | Large diff; (3) and (4) exceed blueprint reuse scope and lengthen the freeze |
| B: Split into a separate issue (**Adopted**) | Restore 10 items in this PR; restore item 11 in upstream form in a separate issue | No additions in this PR; uncount in ledger and link the separate issue | Amends the earlier ruling ("all 11 in one PR"); (2) to (5) layer onto value operations in #2516 |

Version 1's proposal (reading the `RunnableGraph` value twice) does not read the outlet and was discarded (Section 7.1).

### 11.2 Open items (to decide and verify in Stage 2)

| # | Item | Handling |
|---|---|---|
| U2 | Items 6 to 8 and Section 4.2 `GraphFragment` depend on the landed #2499 version | Make #2499 a prerequisite for the freeze (Section 8.2); re-check Section 4.2 against the landed API (including public `TypedFlowStage` and `add_with_attributes` from `8e0fe18dd`) |
| U5 | (Version 2) Overlapping companion blanket impls | Closed. Version 3 unifies stage creation into one signature with no blanket impl (Section 4.3) |
| U8 | Freeze duration (~2 days) is an estimate | Revisit after the start-of-freeze recount |
| U10 | Extraction shape for putting value-op renumbering and consumption rules into Lean | Section 10. Decide the domain extraction shape in Stage 2 |
| U11 | Split between async callback dequeue and execution (checks 1 and 3) and post-stop feedback | Could not be verified in the prototype because `AsyncCallback` is not on `main`. After 6B-2 unifies `AsyncCallback`, select public-path stop points and verify with `blueprint_reuse_callbacks.qnt` and MBT |
| U12 | Whether to add `Send + Sync` to the 4 DSL closure types | Not added in this PR (Sections 4.1 and 4.4). Decide separately if a `Send + Sync` user function needs to capture a DSL blueprint |
| U14 | Passing timer registry and async input binding via `MaterializationEnv` | Prototype verified only supervisor in env. Verify in Stage 2 using the tests in Section 9.6 |
| U13 | Targets without pointer-width atomics (`thumbv6m`) | Prototype built only on `thumbv7em` (which has pointer-width atomics). Stage 2 uses `crate::kernel::sync::{Arc, Weak}`; verify `thumbv6m` when introducing #243 |

Version 1's U1 moved to Q1. U3, U4, U6, U7, and U9 were closed per Section 12.

## 12. Disposition of review findings

### 12.1 Version 1 review (`review.md`)

Addressed in Version 2; where Version 3 changed the shape, that is noted at the end of the row.

| Finding (`review.md`) | Disposition | Basis and fix in this version | State added by fix and whether needed |
|---|---|---|---|
| 1. Cloning a value-bearing `PartialGraph` shares its value (U9) | Fixed | Confirmed that `map_result` / `from_stage` in `8e0fe18dd K:kernel/graph_ops/graph_fragment.rs` and `from_flows_mat` / `atop_mat` in `bidi_flow.rs` created values and ran combines at embedding time. Upstream creates values and runs combines at materialization time (`P:impl/PhasedFusingActorMaterializer.scala:532-563`, `P:scaladsl/Graph.scala:1725-1753`). Set the Section 3 boundary ("embedding only records; materialization creates everything") and replaced with `MatExpr` and `ClosedGraph` in Section 4.2, dropping U9. Prototype verified that embedding a cloned `PartialGraph` twice and materializing twice never shares values. In Version 3, replaced `MatExpr` with `Mat` and value operations (Section 12.2 items 1 and 2) | Production: per-materialization value storage (`MatSlots`). Needed; corresponds to upstream's `matValueStack` (`P:impl/PhasedFusingActorMaterializer.scala:532-563`). Lives only during materialization, not in blueprints. Value operations are an immutable record, not state |
| 2. Item 11 (`GraphMatValueSpec`) receives the value from the stream outlet (U1) | Escalated (Q1); owner ruled Option B (split to #2516) | Verified `T:scaladsl/GraphMatValueSpec.scala:276-293` and `P:scaladsl/Graph.scala:1787-1791`. Discarded the value-only substitute proposal. Recorded ruling in Section 11.1. This PR restores 10 items and uncounts L282 in `ledger/nodes.yaml` referencing #2516 | None in this PR. In #2516, `materialized_value()` stage holds one value per materialization (matching upstream `Source.maybe` promise) |
| 3. How to repeatedly embed non-`Clone` stages | Fixed | Verified `K:kernel/graph_ops/graph_dsl.rs:78-83` and `8e0fe18dd` `from_stage` move stages. Introduced `StageRef<G>` (wrapping a stage once in `Arc`) accepted via `impl Into<StageRef<G>>` by `add`, `add_mat`, `from_stage`, and `from_flow_stage` (Section 4.2). Prototype confirmed `impl Into<Arc<G>>` fails type inference | None. `StageRef` is an immutable handle |
| 4. Runtime state in TCP and similar stages | Fixed | Verified SHAs `d2342ce30`, `25cee69c6`, `29b539890`, `61c2164ae`, and `b8257167f`. Split blueprint vs. per-materialization state per workstream in Section 6. Incoming TCP fails on 2nd materialization per upstream (`P:impl/io/TcpStages.scala:544-545`). Shared KillSwitch stays shared per upstream | Production: one "materialized" flag on incoming TCP. Needed; corresponds to upstream `hasBeenCreated` (`P:impl/io/TcpStages.scala:544-545`). Other workstreams only move existing blueprint state into logic or values |
| 5. Public API type bounds (U4, U6) | Partially fixed, partially rebutted | Fixed: documented per-location bounds in Section 4.4, uncompilable `Cell` patterns, and `AtomicUsize` equivalents. Kept `RetryFlow` `inner` as `Fn` only (`K:async_time/retry_flow.rs:25`). Documented `Sync` on stage values (`RecoverSource`, `ExpandStage`, `GraphVecSource`, 4D) in Sections 4.4, 5.2, and 6. Added missing `FlowWithContext` (8 methods), `try_extrapolate`, and `BatchStage` (6 methods) to Section 5.3. Rebuttal (U6): keep `mat` on `Flow::from_function` with `Mat: Clone` instead of forcing `NotUsed`. `mat` is a user-supplied constant; upstream `mapMaterializedValue(_ => m)` (`P:scaladsl/Flow.scala:169`) also returns the same object to every materialization. Callers needing per-run values construct them in `Flow::from_materializer` (already used in `TK:tests/from_materialization_spec.rs:49-57`). This does not violate library-state isolation (Section 3), and `examples/examples/stream/classic/stream_quickstart_sample.rs:111-118` keeps working | None (bounds only) |
| 6. Factory call timing | Fixed | Verified `P:impl/fusing/IteratorSource.scala:44-78`, `T:scaladsl/SourceSpec.scala:595-620`, `P:impl/io/InputStreamSource.scala:51-63`, and `P:impl/fusing/Ops.scala:2373-2412`. Dropped `factoryOncePerRun`, specified per-API triggers and failure handling in Section 5.4, and changed Quint to `factoryCallsFollowTriggers`. Specified panic handling for `RecoverSource` factories | None in production (call timing unchanged; `RecoverSource` replaces stored iterator with factory). Spec adds trigger counter (`factoryTriggers`), needed for observation |
| 7. Gaps in Quint and MBT | Fixed | Rewrote Section 9: index observations by materialization and embedding position, separate wiring from materialization, match outputs / per-pair `IoResultFuture` / shared counter sequences. Expanded to 6 negative controls with explicit divergent observations and transitions. Added checks (1) to (3) | Spec variables only (Section 9.1: per-run/embedding observations, callback queueing, reentrancy). Not production state; needed to express the observations. Split if exceeding 48 s |
| Addition: 18 kept `FnOnce` entry points | Fixed | Removed `pub(crate)` `AsyncTimeChain` entry and added `AsyncTimeProbe::invoke` (Section 5.1) | None |
| Addition: difference between 16 and 15 | Fixed | Stated the counting criteria in Section 5.1 | None |
| Addition: completion handling in 4 I/O stages / `Foreach` / `OnComplete`, and init of 3 value-state stages | Fixed | Section 4.3 | None (`OnCompleteSink` notified flag simply moves existing `CompletionCallback` `Option::take` into logic) |
| Addition: per-commit compilability, `examples/`, and doctests | Fixed | Section 8.2 (migrate types, impls, and direct callers in the same commit) and added `examples` to the Section 8.3 script | None |
| Addition: evaluate Lean after redesign | Fixed | Section 10; flagged value-op renumbering and consumption rules as expected Lean targets | None |
| Addition: `spin::Mutex` for tests only | Fixed | Section 4.4 | None |
| U3 (companion trait) | Fixed (reshaped in Version 3) | Version 2 added a companion trait. Version 3 removed it and unified the 4 stage traits onto one signature with `type Mat` (Section 4.3), keeping `add_mat` and `add` (which still triggers creation side effects) in `GraphDsl` (Section 4.2) | None (values already exist in blueprints; only creation timing moves to materialization) |
| U7 (suggestion to materialize `failingMap` 3 times inside 1 test) | Rebutted | Upstream has 3 separate test cases (`T:scaladsl/FlowSupervisionSpec.scala:40-52`) and the ledger counts cases 1:1. Merging them breaks 1:1 tracking. Keep 3 tests sharing one blueprint via file-level `static` `LazyLock` (tests run with `std`) | Tests only (one `static` blueprint) |
| U2, U5, U8 | U2 and U8 stay open; U5 closed in Version 3 (Section 11.2) | - | None |
| Minor: `RunnableGraph` upstream citation | Fixed | `P:scaladsl/Flow.scala:784,800` (Version 1 misquoted `Graph.scala`) | None |
| Minor: visibility of `materialize_with_attrs`, `ExpandStage` row | Fixed | Sections 4.1 and 4.3 | None |

### 12.2 Re-review (`review-2.md`)

In Version 3, rather than editing prose alone, changes were first verified with the throwaway prototype and Quint (`proto.md`). All "tests" below are prototype crate tests that passed.

| Finding (`review-2.md`) | Disposition | Verified tests and fix in this version | State added by fix and whether needed |
|---|---|---|---|
| 1. Cloning a value expression allows double extraction or cross-builder use | Fixed | Replaced `MatExpr` with non-`Clone` `Mat<M>` carrying builder ID (Section 4.2). Tests: `v2_cloned_expr_takes_one_slot_twice` (reproduces Version 2 bug), `compile_fail` doctest, `v3_value_from_another_builder_is_rejected`, `v3_nested_partial_embedded_twice_has_its_own_values`. Quint: `consumeOnce` `[ok]` and `consumeOnceClonedExpr` `[violation]` (Section 9.1) | Production: builder ID on value handle. Needed to reject foreign-builder values. Value slots exist only during materialization |
| 2. Discarded-branch transforms never run; builder closure called on every embedding | Fixed | Record value operations in embedding order and run all of them on materialization; run user block once in `PartialGraph::create` (Section 4.2). Tests: `v2_discarded_transform_never_runs`, `v3_discarded_transform_runs_before_later_stages_are_created`, `v2_fragment_runs_the_user_block_on_every_embedding`, `v3_partial_graph_runs_the_user_block_once`. Quint: `branchRuns` `[ok]` and `branchRunsRootOnly` `[violation]` | Production: value operations (immutable record, not state) |
| 3. 2nd incoming TCP materialization must fail immediately; outgoing TCP must not connect until started | Fixed | Stage creation and `materialize` return `Result` (Section 4.3). Claim ownership flag at stage creation; start connecting in `pre_start` (Section 6). Tests: `v3_incoming_connection_second_materialization_fails_at_once`, `v2_incoming_connection_second_materialization_reports_success`, `v3_outgoing_connection_connects_only_when_started`, `v3_failed_materialization_releases_what_it_made` | Keeps incoming flag from Version 2; no new state |
| 4. Shared handle with typed ports and `PartialGraph<S>` port renumbering | Fixed | Layered typed facade (`TypedFlow<I, O>`) on `StageRef` and required `Reindex` on shapes (Section 4.2). In Version 4, replaced with associated-type `TypedFlow<S>` and port-enumerating `Shape` (Section 12.3 items 2 and 4). Tests: `v3_one_typed_handle_embedded_twice_and_used_linearly`, `v3_partial_graph_ports_are_renumbered_on_each_embedding` | None |
| 5. Shared KillSwitch materialized value and unstarted-drop listener leak | Fixed | Shared materialized value is the switch itself; register in `pre_start` and unregister via `Drop` on a logic-owned guard (Section 6). Tests: `v3_shared_switch_is_the_value_of_every_materialization_and_stops_all`, `v3_unstarted_or_unfinished_interpreter_leaves_no_listener`, `v3_switch_stopped_before_start_completes_at_start`, `v2_listener_registered_at_creation_leaks_when_never_started` | Production: registration guard inside logic. Needed to unregister even when `post_stop` never runs |
| 6. 7B-1 observation state and one-shot construction | Fixed | Return observation of `FlattenMergeStage`, `PrefixAndTailStage`, and `SubFlowMerge` as materialized values (Section 6). Added `create_logic<T>` and `create_logics` to Section 8.3 script. Tests: `v2_observer_in_blueprint_is_shared_by_runs`, `v3_observer_is_a_value_of_each_run` (verified on prototype stages of the same shape because 7B-1 is unmerged) | None (moves blueprint state to materialized value) |
| 7. Planned Quint/MBT transitions not replayable | Partially fixed, partially deferred | Fixed: split specs per invariant to fit in 48 s (Section 9.1); verified replay paths in prototype tests (Section 9.3); defined capture pattern to detect cloned functions (Section 9.2 item 3; tests: `mutant_copied_user_function_restarts_the_count`, `mutant_with_plain_arc_capture_is_not_visible`); modeled reentrancy via `RecoverSource` factory (`compile_fail` doctest); placed `AsyncTimeChain` replays in testkit tests. Deferred: callback dequeue vs. execution split waits for 6B-2 `AsyncCallback` unification (Section 11.2, U11); supervision `Restart` replay waits for general `Source.fromIterator` | Spec variables only |
| Prior verdict 5 (`Send + Sync` on `MatExpr`) | Fixed | Value-op functions require `Fn + Send + Sync`; documented in Section 4.4 that local-capturing `FnOnce` transforms are not supported | None |
| Verdict on U6 rebuttal (document per-run `clone` of `mat`) | Fixed | Documented public contract on `Flow::from_function` row in Section 5.2 ("clones `mat` per materialization; pass a shared handle for identity, or use `from_materializer` for distinct values") | None |
| APIs omitted from Section 3 table (ActorRef source, rest of 7B-1, 2 `Sink::from_materializer` methods, `to_mat`/`run_with`, `add_with_detached_inputs`/`build_parts`, `BufferStage`/testkit probes, compression DSL) | Partially fixed | Added ActorRef source and remaining 7B-1 stages to Section 6; documented migrating `build_parts` to `build(...)?.materialize()` in Section 4.2. Remaining items follow the Section 3 rule (config in blueprint, state/values per materialization) and will be checked one by one in the start-of-freeze recount (Section 8.3) | None |
| `cargo check --all-targets` omits doctests; `&self + Sync` and `Box<dyn FnMut>` must migrate together | Fixed | Added `cargo test --doc` to per-commit checks in Section 8.2, and required migrating stage traits and their held user-function types in the same commit | None |
| `thumbv7em` has pointer-width atomics | Added | Stage 2 uses `crate::kernel::sync::{Arc, Weak}` and builds trait objects via `Arc::from(Box::new(v) as Box<dyn ...>)`. Targets without pointer-width atomics (`thumbv6m`, #243) will be checked separately (Section 11.2, U13) | None |

### 12.3 Version 3 vs. prototype cross-check (`check-v3.md`)

For all 4 design findings, tests were written first to confirm divergence from upstream (failure) under Version 3 before fixing. Tests live in `proto-src/tests/review3_items.rs` and `review3_wiring.rs`, and doctests in `proto-src/lib.rs`. In the Version 4 prototype, 153 integration tests (136 from Version 3, 10 added, and 2 rewritten) plus 8 doctests passed.

| Finding | Disposition | Failing test / observation under Version 3 | Passing test under Version 4 | State added by fix and whether needed |
|---|---|---|---|---|
| 1. No way to pass target supervisor to stage creation | Fixed | `v3_supervisor_fixed_in_the_blueprint_registers_in_the_wrong_place` (registers in the original supervisor even when materialized in another env; kept as a regression test expecting Version 3's bug) | `v4_source_registers_in_the_supervisor_of_each_materialization`, `v4_registration_failure_fails_the_materialization_itself`. Quint: `runIsolationOk` `[ok]` and `runIsolationFixedEnv` `[violation]` (`registeredInOwnEnv`) | Production: per-materialization env (`MaterializationEnv`). Needed; upstream also passes materializer to stages at materialization time (`P:impl/ActorRefSource.scala:47-71`). Not stored in blueprints |
| 2. No way for linear stages to preserve input, output, and value types | Fixed | `v3_untyped_wrapper_accepts_a_stage_of_another_type` (embeds an `i32 -> String` stage as `i32 -> i32`, leaving the sink receiving nothing) | `compile_fail` doctest for mismatched pair and positive doctest for matching pair; `v4_single_switch_value_is_new_for_each_embedding`, `v4_shared_switch_value_is_the_owner_for_each_embedding`, rewritten `v3_one_typed_handle_embedded_twice_and_used_linearly` and `v3_partial_graph_ports_are_renumbered_on_each_embedding` | None (type structure only) |
| 3. No path to pass the same `RecoverSource` to both main stream and recovery | Fixed | `compile_fail` doctest passing `RecoverSource` as main source (no type existed in Version 3) | `v4_one_blueprint_is_the_stream_and_its_recovery`, `v4_same_blueprint_runs_again_independently`, positive doctest passing source blueprint as main source | None (make `RecoverSource` internal and add public source blueprint) |
| 4. No wiring validation when constructing `PartialGraph` | Fixed | `partial_graph_rejects_a_shape_that_leaves_an_open_port_out` and `connect_rejects_a_port_that_does_not_exist` (both failed in Version 3: the former returned `Ok` and the latter accepted a nonexistent port) | Both tests pass in Version 4 prototype | None (port enumeration on `Shape` and set comparison) |
| Addition: production paths for shared KillSwitch and TCP | Deferred to Stage 2 | - | Section 9.6 table (test names and commit steps) | - |
| Addition: 1:1 MBT replay granularity, `runIsolation` interleaving replay, foreign-builder values | Deferred to Stage 2 | - | Section 9.6 table | - |
| Addition: abnormal transitions (1) to (3) | (1) and (3) deferred to Stage 2 (U11); (2) prototype scope documented in Section 9.5 | - | Section 9.6 table | - |
| Addition: `build_parts` callers and test-only setters | Fixed | - | Section 4.2 (interpreter entry point in testkit; cancellation policy via pre-materialization attributes) | None |
| Addition: #2499 API (`GraphFragment`, `GraphFlow`, `BidiFlow`) and `BidiFlow::coupled` attributes | Partially fixed | - | Section 4.2 (build on `PartialGraph`). Move cancellation-policy reading in `BidiFlow::coupled` from construction time to `cx.inherited` in stage creation. Check each API during start-of-freeze recount (Section 8.3) | None |
| Addition: `Shape` impl coverage and `S: Clone` on `PartialGraph` | Fixed | - | Section 4.2 (implement `Shape` for `Inlet`, `Outlet`, `FlowShape`, `UniformFanOutShape`, `UniformFanInShape`, `BidiShape`, and tuples; prototype implemented the first 4 plus `()`. `PartialGraph`'s `Clone` does not require `S: Clone` because `reindex` builds a new shape) | None |
| Addition: `from_materializer` call-timing difference (fraktor runs in build closure vs. upstream `preStart`) | Kept (existing difference) | - | Section 3 table and Section 5.4 row (unchanged). Check whether mid-materialization failure of another stage yields observable differences when porting `FromMaterializationSpec` in Stage 2 | None |
| Minor: `AtomicU64` on `thumbv7em` and stale counts | Fixed | - | Generate production builder IDs via pointer-width atomics or owner identity so wrap-around cannot accept another builder (U13). Added cross-check count (total 41) to Section 4.5 | None |
