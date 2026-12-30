# fraktor-examples

English | [日本語](README.ja.md)

`fraktor-examples` is a standalone workspace crate outside `crates/` dedicated to runnable examples.
Each example imports types directly from their defining crate paths (`fraktor_actor_port::...`, `fraktor_actor_kernel::...`, `fraktor_actor_adaptor_std::...`, `fraktor_actor_typed_kernel::...`, etc.) without relying on convenience re-exports.

## Folder Layout

The folders of `examples/examples/` follow the `crates/<group>/<role>` split.

| Folder | Contents |
|---|---|
| `actor/classic/` | Classic actors |
| `actor/typed/` | Typed actors |
| `actor/adaptor/` | Execution adaptors, custom ports, and the smoke example |
| `persistence/typed/` | Typed persistence |
| `stream/classic/` | Streams on the `fraktor-stream` and `fraktor-stream-kernel` APIs |
| `stream/typed/` | Typed stream API |
| `coordination/` | Leases with `fraktor-coordination` |
| `edge/` | Edge gateway and devices |
| `remote/` | Artery TCP remoting |

These folders are planned. Create each one together with its first example.

| Folder | Contents |
|---|---|
| `persistence/classic/` | Classic persistence |
| `config/` | Configuration |
| `cluster/` | Cluster |
| `wasm/` | WebAssembly |

To add an example:

1. Create `examples/examples/<group>/<role>/<example-name>.rs` (or `examples/examples/<group>/<example-name>.rs` for role-less groups such as `remote/`, `config/`, `edge/`, `coordination/`, `cluster/`, and `wasm/`).
2. Put its expected stdout in the matching path `examples/expected/<group>/<role>/<example-name>.out` (or `examples/expected/<group>/<example-name>.out` for role-less groups).
3. Add an `[[example]]` entry with `name` and `path` to `examples/Cargo.toml`. Cargo does not discover examples by itself (`autoexamples = false`).
4. Add a new folder to `FOLDERS` in `examples/tests/example_pair_matrix.rs`. Add a Classic or Typed example to the [pair matrix](#pair-matrix) as well.

## Running Examples

```sh
cargo run -p fraktor-examples --example <example-name>
```

Minimal smoke example:

```sh
cargo run -p fraktor-examples --example smoke_hello
```

Comparing `std` and `tokio` adaptors:

```sh
cargo run -p fraktor-examples --example adaptor_std_hello
cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio
cargo run -p fraktor-examples --example typed_adaptor_std_hello
cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio
```

Custom `fraktor-actor-port` implementation:

```sh
cargo run -p fraktor-examples --example custom_port_minimal
```

Artery TCP remoting examples (ephemeral `127.0.0.1:0` loopback sockets):

```sh
cargo run -p fraktor-examples --example remote_ping_pong
cargo run -p fraktor-examples --example remote_actor_selection
cargo run -p fraktor-examples --example remote_association_lifecycle
```

Edge gateway example (in-memory links and a virtual clock, no sockets):

```sh
cargo run -p fraktor-examples --example edge_gateway_lifecycle
```

Lease acquire and release with `fraktor-coordination`:

```sh
cargo run -p fraktor-examples --example coordination_lease_lifecycle
```

Stream IO examples (the TCP example uses a free loopback port):

```sh
cargo run -p fraktor-examples --example stream_io_framing_compression
cargo run -p fraktor-examples --example stream_tcp_echo
```

Persistence examples (in-memory journal, snapshot store, and durable state store):

```sh
cargo run -p fraktor-examples --example persistence_event_sourced_typed
cargo run -p fraktor-examples --example persistence_durable_state_typed
```

## `no_std` and Embedded Build Verification

`examples/src/no_std_minimal.rs` drives `fraktor-actor-kernel` using `alloc` alone, without `std` or `fraktor-actor-adaptor-std`.
It has no binary entry point and consists of a library module plus an integration test (`examples/tests/no_std_minimal_test.rs`).
Disabling the default `std` feature on `fraktor-examples` compiles the library in `no_std` mode with only `no_std_minimal` enabled.
Verification without `std` covers the library (`cargo check` for `thumbv7em-none-eabihf`) and `no_std_minimal_test`.
All other examples and tests require `std`, so `--no-default-features` cannot be combined with `--examples` or `--tests`.
Run the embedded build check and host tests with:

```sh
cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf
cargo test -p fraktor-examples --test no_std_minimal_test
cargo test -p fraktor-examples --no-default-features --test no_std_minimal_test
```

The embedded `cargo check` also runs in CI (`cargo check (no_std, thumbv7em)`) and in `scripts/check_pr.sh` (`[rust 4/7] cargo check (no_std, thumbv7em)`), treating warnings as errors.

## Expected Output Verification

Expected stdout for each example lives in `examples/expected/<group>/<role>/<example-name>.out`.
Verify all examples against their expected output using either command (add `--all-features` to include feature-gated examples):

```sh
cargo test -p fraktor-examples
uv run python3 scripts/check_examples_output.py --all-features
```

## Classic and Typed Comparison

Use this table to compare Classic and Typed examples across common topics and sample applications.

| Topic | Classic | Typed | Key Difference |
|---|---|---|---|
| Hello world and actor creation | [`classic_01_hello`](examples/actor/classic/classic_01_hello.rs) | [`typed_intro_hello_world`](examples/actor/typed/typed_intro_hello_world.rs) | `Props` and `actor_of` with untyped `tell` vs. guardian `Behavior` and typed `ActorRef<T>` |
| Request-response and ask | [`classic_02_request_response_ask`](examples/actor/classic/classic_02_request_response_ask.rs) | [`typed_request_response`](examples/actor/typed/typed_request_response.rs), [`typed_actor_ask`](examples/actor/typed/typed_actor_ask.rs), [`typed_actor_ask_with_status`](examples/actor/typed/typed_actor_ask_with_status.rs), [`typed_standalone_ask`](examples/actor/typed/typed_standalone_ask.rs), [`typed_standalone_ask_with_status`](examples/actor/typed/typed_standalone_ask_with_status.rs) | Implicit `sender()` and `ask_with_timeout` vs. explicit `reply_to`, `ActorContext::ask` / `ask_with_status`, and `AskPattern::ask` / `ask_with_status` |
| Pipe async results to self | [`classic_pipe_to`](examples/actor/classic/classic_pipe_to.rs) | [`typed_pipe_to_self`](examples/actor/typed/typed_pipe_to_self.rs) | `AskFuture::pipe_to` vs. `ActorContext::pipe_to_self` |
| Per-session child | [`classic_per_session_child`](examples/actor/classic/classic_per_session_child.rs) | [`typed_per_session_child`](examples/actor/typed/typed_per_session_child.rs) | Per-request child via `context.actor_of` vs. `ActorContext::spawn_anonymous` |
| Aggregator | [`classic_aggregator`](examples/actor/classic/classic_aggregator.rs) | [`typed_aggregator`](examples/actor/typed/typed_aggregator.rs) | Multi-reply aggregation with receive timeout and `message_adapter` in Typed |
| Tail chopping | [`classic_tail_chopping`](examples/actor/classic/classic_tail_chopping.rs) | [`typed_tail_chopping`](examples/actor/typed/typed_tail_chopping.rs) | Delayed fallback queries returning the first reply or final timeout |
| Lifecycle, stop, and watch | [`classic_lifecycle_stop_watch`](examples/actor/classic/classic_lifecycle_stop_watch.rs) | [`typed_lifecycle_watch`](examples/actor/typed/typed_lifecycle_watch.rs) | Lifecycle hooks and `PoisonPill` / `Kill` vs. `Behaviors::stopped`, `watch_with`, and `PostStop` / `Terminated` signals |
| Graceful stop | [`classic_graceful_stop`](examples/actor/classic/classic_graceful_stop.rs) | [`typed_graceful_stop`](examples/actor/typed/typed_graceful_stop.rs) | `graceful_stop_with` with a custom `Shutdown` message and behavior switch |
| Coordinated shutdown | [`classic_coordinated_shutdown`](examples/actor/classic/classic_coordinated_shutdown.rs) | [`typed_coordinated_shutdown`](examples/actor/typed/typed_coordinated_shutdown.rs) | Phase tasks and actor termination tasks (`TypedActorRefOps::to_classic` in Typed) |
| Supervision and fault handling | [`classic_supervision_strategies`](examples/actor/classic/classic_supervision_strategies.rs), [`classic_fault_handling_sample`](examples/actor/classic/classic_fault_handling_sample.rs) | [`typed_supervision_strategies`](examples/actor/typed/typed_supervision_strategies.rs), [`typed_supervision_lifecycle`](examples/actor/typed/typed_supervision_lifecycle.rs), [`typed_supervision_bubbling`](examples/actor/typed/typed_supervision_bubbling.rs) | Parent `SupervisorStrategy` vs. `Behaviors::supervise` wrapping and `DeathPactError` bubbling |
| Backoff supervision | [`classic_backoff_supervisor`](examples/actor/classic/classic_backoff_supervisor.rs) | [`typed_supervision_backoff`](examples/actor/typed/typed_supervision_backoff.rs) | `BackoffSupervisor` and `BackoffOpts` vs. `SupervisorStrategy::restart_with_backoff` |
| Actor timers | [`classic_timers`](examples/actor/classic/classic_timers.rs) | [`typed_timer_buncher`](examples/actor/typed/typed_timer_buncher.rs) | Classic `Timers` vs. `Behaviors::with_timers` |
| Scheduler | [`classic_scheduler`](examples/actor/classic/classic_scheduler.rs) | [`typed_scheduler`](examples/actor/typed/typed_scheduler.rs) | `ActorSystem::scheduler()` one-off, fixed-delay, fixed-rate, and cancellation |
| Receive timeout | [`classic_receive_timeout`](examples/actor/classic/classic_receive_timeout.rs) | [`typed_receive_timeout`](examples/actor/typed/typed_receive_timeout.rs) | `ReceiveTimeout` message vs. `ActorContext::set_receive_timeout` and `cancel_receive_timeout` |
| Behavior switching and FSM | [`classic_hotswap_become`](examples/actor/classic/classic_hotswap_become.rs), [`classic_fsm_buncher`](examples/actor/classic/classic_fsm_buncher.rs) | [`typed_hotswap_become`](examples/actor/typed/typed_hotswap_become.rs), [`typed_fsm_buncher`](examples/actor/typed/typed_fsm_buncher.rs) | `change_behavior` / `push_behavior` and `Fsm` vs. returning the next `Behavior` |
| Stashing | [`classic_stash_protocol`](examples/actor/classic/classic_stash_protocol.rs) | [`typed_stash_buffer`](examples/actor/typed/typed_stash_buffer.rs) | `stash` / `unstash_all` vs. `Behaviors::with_stash` and `StashBuffer` |
| EventStream and dead letters | [`classic_event_stream_dead_letter`](examples/actor/classic/classic_event_stream_dead_letter.rs) | [`typed_event_stream`](examples/actor/typed/typed_event_stream.rs) | `EventStream` subscription to `DeadLetter` and superclass channels |
| Routers | [`classic_router_pool_group`](examples/actor/classic/classic_router_pool_group.rs), [`classic_consistent_hashing_router`](examples/actor/classic/classic_consistent_hashing_router.rs), [`classic_custom_routing_logic`](examples/actor/classic/classic_custom_routing_logic.rs), [`classic_worker_pool`](examples/actor/classic/classic_worker_pool.rs) | [`typed_routers`](examples/actor/typed/typed_routers.rs), [`typed_consistent_hashing_router`](examples/actor/typed/typed_consistent_hashing_router.rs) | Classic pool, group, consistent-hashing, and custom `RoutingLogic` vs. `Routers::pool` and `Routers::group` |
| Logging | [`classic_logging`](examples/actor/classic/classic_logging.rs) | [`typed_logging`](examples/actor/typed/typed_logging.rs) | `Props::diagnostic` and `EventFilter` vs. `ActorContext::log()` and `LoggingTestKit` |
| Mailbox selection | [`classic_mailbox_selection`](examples/actor/classic/classic_mailbox_selection.rs) | [`typed_mailbox_selection`](examples/actor/typed/typed_mailbox_selection.rs) | `Props::with_mailbox` vs. `spawn_with_props` mailbox selection |
| Dispatcher selection | [`classic_dispatcher_selection`](examples/actor/classic/classic_dispatcher_selection.rs) | [`typed_dispatcher_selection`](examples/actor/typed/typed_dispatcher_selection.rs) | `Props::with_dispatcher` vs. `spawn_with_props` dispatcher selection |
| Testing (TestKit) | [`classic_testkit_guide`](tests/classic_testkit_guide.rs) (test) | [`typed_sync_testing`](tests/typed_sync_testing.rs), [`typed_async_testing`](tests/typed_async_testing.rs), [`typed_manual_time_test`](tests/typed_manual_time_test.rs) (tests) | `FraktorSpec`, `TestProbe`, and `TestActorRef` vs. `BehaviorTestKit`, `ActorTestKit`, and deterministic time with `ManualTime` |
| Mini app: rate limiter | [`classic_mini_rate_limiter`](examples/actor/classic/classic_mini_rate_limiter.rs) | [`typed_mini_rate_limiter`](examples/actor/typed/typed_mini_rate_limiter.rs) | Token replenishment, FIFO wait queue, and rejection when full |
| Mini app: bank account | [`classic_mini_bank_account`](examples/actor/classic/classic_mini_bank_account.rs) | [`typed_mini_bank_account`](examples/actor/typed/typed_mini_bank_account.rs) | In-memory open, deposit, withdraw, query, close, and limit checks |
| Mini app: chat room | [`classic_mini_chatroom`](examples/actor/classic/classic_mini_chatroom.rs) | [`typed_mini_chatroom`](examples/actor/typed/typed_mini_chatroom.rs) | `ChatRoom`, `Session`, and `Gabbler` broadcast protocol |
| Tutorial: IoT device hierarchy | [`classic_iot_tutorial`](examples/actor/classic/classic_iot_tutorial.rs) | [`typed_iot_tutorial`](examples/actor/typed/typed_iot_tutorial.rs) | `IotSupervisor`, `Device`, `DeviceGroup`, `DeviceManager`, and `DeviceGroupQuery` |

### Model-Specific Equivalents and Typed-Only Patterns

Some patterns belong to only one actor model or map to a different mechanism in the other model.

| Concept | Classic | Typed | Notes |
|---|---|---|---|
| Actor discovery | [`classic_03_selection_identify`](examples/actor/classic/classic_03_selection_identify.rs) (`ActorSelection` / `Identify`) | [`typed_receptionist`](examples/actor/typed/typed_receptionist.rs) (`Receptionist`) | Typed replaces path lookup with typed service registration and subscription |
| Publish-subscribe | [`classic_event_bus`](examples/actor/classic/classic_event_bus.rs) (`EventBus`) | [`typed_pubsub_topic`](examples/actor/typed/typed_pubsub_topic.rs) (`Topic`) | Classic classifies events with `EventBus`; Typed uses typed `Topic` actors |
| Protocol adaptation | None needed (untyped `Message`) | [`typed_adapted_response`](examples/actor/typed/typed_adapted_response.rs) (`message_adapter`) | Typed adapts foreign reply types into the actor's own command enum |
| Behavior interception | None (Classic uses `Actor` trait methods) | [`typed_behavior_interceptor`](examples/actor/typed/typed_behavior_interceptor.rs) (`Behaviors::intercept`) | Wraps typed behaviors with reusable partial handlers (fraktor extension) |
| Typed protocol style guide | None (Typed-specific) | [`typed_style_guide`](examples/actor/typed/typed_style_guide.rs) | Enum protocol layout, visibility rules, factory functions, and functional style |

### Pair Matrix

The table above compares topics. This matrix lists every Classic and Typed example exactly once.
`examples/tests/example_pair_matrix.rs` checks it against the files. When you add, rename, or remove an example, update that test and both README files.

#### Pairs with the Same Name

<a id="pairs-same-name"></a>

Only the `classic_` or `typed_` prefix differs.

| Purpose | Classic | Typed |
|---|---|---|
| Aggregate replies | [`classic_aggregator`](examples/actor/classic/classic_aggregator.rs) | [`typed_aggregator`](examples/actor/typed/typed_aggregator.rs) |
| Consistent-hashing router | [`classic_consistent_hashing_router`](examples/actor/classic/classic_consistent_hashing_router.rs) | [`typed_consistent_hashing_router`](examples/actor/typed/typed_consistent_hashing_router.rs) |
| Coordinated shutdown | [`classic_coordinated_shutdown`](examples/actor/classic/classic_coordinated_shutdown.rs) | [`typed_coordinated_shutdown`](examples/actor/typed/typed_coordinated_shutdown.rs) |
| Select a dispatcher | [`classic_dispatcher_selection`](examples/actor/classic/classic_dispatcher_selection.rs) | [`typed_dispatcher_selection`](examples/actor/typed/typed_dispatcher_selection.rs) |
| Finite state machine | [`classic_fsm_buncher`](examples/actor/classic/classic_fsm_buncher.rs) | [`typed_fsm_buncher`](examples/actor/typed/typed_fsm_buncher.rs) |
| Graceful stop | [`classic_graceful_stop`](examples/actor/classic/classic_graceful_stop.rs) | [`typed_graceful_stop`](examples/actor/typed/typed_graceful_stop.rs) |
| Swap behaviors at run time | [`classic_hotswap_become`](examples/actor/classic/classic_hotswap_become.rs) | [`typed_hotswap_become`](examples/actor/typed/typed_hotswap_become.rs) |
| IoT tutorial | [`classic_iot_tutorial`](examples/actor/classic/classic_iot_tutorial.rs) | [`typed_iot_tutorial`](examples/actor/typed/typed_iot_tutorial.rs) |
| Logging | [`classic_logging`](examples/actor/classic/classic_logging.rs) | [`typed_logging`](examples/actor/typed/typed_logging.rs) |
| Select a mailbox | [`classic_mailbox_selection`](examples/actor/classic/classic_mailbox_selection.rs) | [`typed_mailbox_selection`](examples/actor/typed/typed_mailbox_selection.rs) |
| Mini app: bank account | [`classic_mini_bank_account`](examples/actor/classic/classic_mini_bank_account.rs) | [`typed_mini_bank_account`](examples/actor/typed/typed_mini_bank_account.rs) |
| Mini app: chat room | [`classic_mini_chatroom`](examples/actor/classic/classic_mini_chatroom.rs) | [`typed_mini_chatroom`](examples/actor/typed/typed_mini_chatroom.rs) |
| Mini app: rate limiter | [`classic_mini_rate_limiter`](examples/actor/classic/classic_mini_rate_limiter.rs) | [`typed_mini_rate_limiter`](examples/actor/typed/typed_mini_rate_limiter.rs) |
| Child per session | [`classic_per_session_child`](examples/actor/classic/classic_per_session_child.rs) | [`typed_per_session_child`](examples/actor/typed/typed_per_session_child.rs) |
| Receive timeout | [`classic_receive_timeout`](examples/actor/classic/classic_receive_timeout.rs) | [`typed_receive_timeout`](examples/actor/typed/typed_receive_timeout.rs) |
| Scheduler | [`classic_scheduler`](examples/actor/classic/classic_scheduler.rs) | [`typed_scheduler`](examples/actor/typed/typed_scheduler.rs) |
| Supervision strategies | [`classic_supervision_strategies`](examples/actor/classic/classic_supervision_strategies.rs) | [`typed_supervision_strategies`](examples/actor/typed/typed_supervision_strategies.rs) |
| Tail chopping | [`classic_tail_chopping`](examples/actor/classic/classic_tail_chopping.rs) | [`typed_tail_chopping`](examples/actor/typed/typed_tail_chopping.rs) |

#### Pairs with Different Names

<a id="pairs-different-name"></a>

The purpose is the same, but the names differ beyond the prefix.

| Purpose | Classic | Typed |
|---|---|---|
| Hello world and actor creation | [`classic_01_hello`](examples/actor/classic/classic_01_hello.rs) | [`typed_intro_hello_world`](examples/actor/typed/typed_intro_hello_world.rs) |
| Request and response | [`classic_02_request_response_ask`](examples/actor/classic/classic_02_request_response_ask.rs) | [`typed_request_response`](examples/actor/typed/typed_request_response.rs) |
| Restart with backoff | [`classic_backoff_supervisor`](examples/actor/classic/classic_backoff_supervisor.rs) | [`typed_supervision_backoff`](examples/actor/typed/typed_supervision_backoff.rs) |
| Event stream and dead letters | [`classic_event_stream_dead_letter`](examples/actor/classic/classic_event_stream_dead_letter.rs) | [`typed_event_stream`](examples/actor/typed/typed_event_stream.rs) |
| Lifecycle, stop, and watch | [`classic_lifecycle_stop_watch`](examples/actor/classic/classic_lifecycle_stop_watch.rs) | [`typed_lifecycle_watch`](examples/actor/typed/typed_lifecycle_watch.rs) |
| Pipe async results to an actor | [`classic_pipe_to`](examples/actor/classic/classic_pipe_to.rs) | [`typed_pipe_to_self`](examples/actor/typed/typed_pipe_to_self.rs) |
| Pool and group routers | [`classic_router_pool_group`](examples/actor/classic/classic_router_pool_group.rs) | [`typed_routers`](examples/actor/typed/typed_routers.rs) |
| Stash messages | [`classic_stash_protocol`](examples/actor/classic/classic_stash_protocol.rs) | [`typed_stash_buffer`](examples/actor/typed/typed_stash_buffer.rs) |
| Actor timers | [`classic_timers`](examples/actor/classic/classic_timers.rs) | [`typed_timer_buncher`](examples/actor/typed/typed_timer_buncher.rs) |

#### Pairs with Different Mechanisms

<a id="pairs-different-mechanism"></a>

Each model meets the same need with a mechanism of its own.

| Purpose | Classic | Typed |
|---|---|---|
| Actor discovery: path selection vs. service registration | [`classic_03_selection_identify`](examples/actor/classic/classic_03_selection_identify.rs) | [`typed_receptionist`](examples/actor/typed/typed_receptionist.rs) |
| Publish-subscribe: event classifiers vs. topic actors | [`classic_event_bus`](examples/actor/classic/classic_event_bus.rs) | [`typed_pubsub_topic`](examples/actor/typed/typed_pubsub_topic.rs) |

#### Classic-Only Examples

<a id="classic-only"></a>

These have no one-to-one Typed counterpart.

| Example | Purpose | Closest example of the other model |
|---|---|---|
| [`classic_custom_routing_logic`](examples/actor/classic/classic_custom_routing_logic.rs) | Custom routing logic | None |
| [`classic_fault_handling_sample`](examples/actor/classic/classic_fault_handling_sample.rs) | End-to-end fault handling app | `typed_supervision_strategies` |
| [`classic_worker_pool`](examples/actor/classic/classic_worker_pool.rs) | Worker pool that replaces stopped workers | `typed_routers` |
| [`stream_custom_graph_stage_sample`](examples/stream/classic/stream_custom_graph_stage_sample.rs) | Custom stream stage | None |
| [`stream_graph_dsl`](examples/stream/classic/stream_graph_dsl.rs) | Stream graph DSL | None |
| [`stream_io_framing_compression`](examples/stream/classic/stream_io_framing_compression.rs) | Framing, compression, and file IO | None |
| [`stream_kill_switch_hub`](examples/stream/classic/stream_kill_switch_hub.rs) | Stream kill switches and hubs | None |
| [`stream_linear_operators_cookbook`](examples/stream/classic/stream_linear_operators_cookbook.rs) | Linear stream operators and sinks | None |
| [`stream_materializer_attributes_sample`](examples/stream/classic/stream_materializer_attributes_sample.rs) | Stream materializer and attributes | None |
| [`stream_quickstart_sample`](examples/stream/classic/stream_quickstart_sample.rs) | Stream quickstart | None |
| [`stream_supervision_error_handling`](examples/stream/classic/stream_supervision_error_handling.rs) | Stream supervision and error handling | None |
| [`stream_tcp_echo`](examples/stream/classic/stream_tcp_echo.rs) | TCP echo server and client | None |

#### Typed-Only Examples

<a id="typed-only"></a>

These have no one-to-one Classic counterpart. `persistence/classic/` has no examples yet, so the persistence examples are listed here too.

| Example | Purpose | Closest example of the other model |
|---|---|---|
| [`persistence_durable_state_typed`](examples/persistence/typed/persistence_durable_state_typed.rs) | Store the latest state under a revision | None |
| [`persistence_event_sourced_typed`](examples/persistence/typed/persistence_event_sourced_typed.rs) | Store events and snapshots | None |
| [`stream_typed_actor_flow_ask`](examples/stream/typed/stream_typed_actor_flow_ask.rs) | Asking a typed actor from a stream | None |
| [`stream_typed_actor_sink_ack`](examples/stream/typed/stream_typed_actor_sink_ack.rs) | Sending a stream to a stateful typed actor | None |
| [`stream_typed_actor_source_backpressure`](examples/stream/typed/stream_typed_actor_source_backpressure.rs) | Feeding a stream from a typed actor | None |
| [`stream_typed_interop`](examples/stream/typed/stream_typed_interop.rs) | Typed actors connected to streams | None |
| [`stream_typed_pubsub_materializer`](examples/stream/typed/stream_typed_pubsub_materializer.rs) | Topics in streams, and materializer lifetimes | None |
| [`typed_actor_ask`](examples/actor/typed/typed_actor_ask.rs) | Ask from inside an actor | `classic_02_request_response_ask` |
| [`typed_actor_ask_with_status`](examples/actor/typed/typed_actor_ask_with_status.rs) | Ask from inside an actor with `StatusReply` | `classic_02_request_response_ask` |
| [`typed_adapted_response`](examples/actor/typed/typed_adapted_response.rs) | Adapt a foreign protocol | None |
| [`typed_behavior_interceptor`](examples/actor/typed/typed_behavior_interceptor.rs) | Intercept a behavior | None |
| [`typed_standalone_ask`](examples/actor/typed/typed_standalone_ask.rs) | Ask from outside the actor system | `classic_02_request_response_ask` |
| [`typed_standalone_ask_with_status`](examples/actor/typed/typed_standalone_ask_with_status.rs) | Ask from outside the actor system with `StatusReply` | `classic_02_request_response_ask` |
| [`typed_style_guide`](examples/actor/typed/typed_style_guide.rs) | Style guide for typed protocols | None |
| [`typed_supervision_bubbling`](examples/actor/typed/typed_supervision_bubbling.rs) | Failure that bubbles up the hierarchy | `classic_supervision_strategies` |
| [`typed_supervision_lifecycle`](examples/actor/typed/typed_supervision_lifecycle.rs) | Children across a restart | `classic_supervision_strategies` |

## Example Index

| # | Example | Topic | Level | Category | Apache Pekko v2.0.0 Upstream Path |
|---|---|---|---|---|---|
| 00 | `smoke_hello` | Minimal smoke test (`ActorSystem` start, send/receive, shutdown) | Intro | classic | None (fraktor extension) |
| 01 | `classic_01_hello` | Actor creation, `Props`, `actor_of`, `tell` | Intro | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#my-actor`, `#creating-props`, `#props-factory`, `#system-actorOf`, `#context-actorOf`, `#tell`) |
| 02 | `classic_02_request_response_ask` | `sender` reply, `forward`, `ask_with_timeout`, `pipe_to`, `Status::failure`, `StatusReply` | Beginner | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#reply-with-sender`, `#ask-pipeTo`, `#forward`, `#using-explicit-timeout`, `#reply-exception`), `docs/src/test/scala/docs/future/FutureDocSpec.scala` (`#pipe-to-usage`) |
| 03 | `classic_03_selection_identify` | `ActorSelection`, wildcards, `Identify` / `ActorIdentity` | Beginner | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#selection-local`, `#selection-wildcard`, `#identify`) |
| 04 | `classic_lifecycle_stop_watch` | Lifecycle hooks (`pre_start` / `post_stop` / `pre_restart` / `post_restart`), initialization, stopping (`stop` / `PoisonPill` / `Kill`), `watch` / `Terminated` | Basic | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`, `docs/src/test/scala/docs/actor/InitializationDocSpec.scala` |
| 05 | `classic_supervision_strategies` | Supervision (`OneForOneStrategy` / `AllForOneStrategy`, 4 directives, escalation, default decider fallback) | Intermediate | classic | `docs/src/test/scala/docs/actor/FaultHandlingDocSpec.scala` |
| 06 | `classic_fault_handling_sample` | End-to-end fault-handling app (`Listener`, `Worker`, `CounterService`, `Counter`, `Storage`, restart limits and reconnect) | Practical | classic | `docs/src/test/scala/docs/actor/FaultHandlingDocSample.scala` |
| 07 | `classic_coordinated_shutdown` | `CoordinatedShutdown` (phase execution, `add_task`, `add_cancellable_task`, `add_actor_termination_task`, custom `Reason`) | Intermediate | classic | `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala`, `docs/src/test/scala/docs/actor/ActorDocSpec.scala` |
| 08 | `classic_event_bus` | `EventBus` 4 classifiers (`LookupEventBus`, `SubchannelClassification`, `ScanningEventBus`, `ActorEventBus`) | Intermediate | classic | `docs/src/test/scala/docs/event/EventBusDocSpec.scala` |
| 09 | `classic_event_stream_dead_letter` | `EventStream` parent-class subscription, `DeadLetter` subscription, `DeadLetterSuppression` | Intermediate | classic | `docs/src/test/scala/docs/event/LoggingDocSpec.scala` |
| 10 | `classic_testkit_guide` (integration test) | Classic TestKit (`FraktorSpec`, `TestProbe`, `within`, `TestActorRef`, `TestFsmRef`, `EventFilter`, parent-child tests) | Intermediate | classic | `docs/src/test/scala/docs/testkit/TestkitDocSpec.scala`, `docs/src/test/scala/docs/testkit/ParentChildSpec.scala` |
| 11 | `classic_timers` | Actor `Timers` (single-shot, key replacement, fixed-delay periodic, cancel) | Intermediate | classic | `docs/src/test/scala/docs/actor/TimerDocSpec.scala` (`#timers`) |
| 12 | `classic_scheduler` | `ActorSystem::scheduler()` (one-off message, closure, fixed-delay/fixed-rate periodic, cancel) | Intermediate | classic | `docs/src/test/scala/docs/actor/SchedulerDocSpec.scala` (`#schedule-one-off-message`, `#schedule-one-off-thunk`, `#schedule-recurring`) |
| 13 | `classic_hotswap_become` | HotSwap (`change_behavior` / `push_behavior` / `pop_behavior`) | Basic | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#hot-swap-actor`, `#swapper`) |
| 14 | `classic_fsm_buncher` | Classic `Fsm` (Buncher, `StateTimeout`, `on_transition_with_data`, `when_unhandled`, `on_termination`) | Intermediate | classic | `docs/src/test/scala/docs/actor/FSMDocSpec.scala` (`#simple-fsm`, `#simple-state`, `#simple-events`, `#when-syntax`, `#transition-syntax`, `#unhandled-syntax`, `#termination-syntax`) |
| 15 | `classic_stash_protocol` | `stash` / `unstash_all` with behavior stack | Basic | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#stash`) |
| 16 | `classic_receive_timeout` | `ReceiveTimeout` and `NotInfluenceReceiveTimeout` | Basic | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#receive-timeout`) |
| 17 | `typed_intro_hello_world` | Typed intro (`HelloWorld`, `HelloWorldBot`, `HelloWorldMain`) | Intro | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala` |
| 18 | `typed_request_response` | Typed interaction (fire-and-forget, `reply_to` request-response) | Intro | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` |
| 19 | `typed_style_guide` | Typed Style Guide (enum protocol, visibility for public/private messages, factory, functional style) | Beginner | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StyleGuideDocExamples.scala` |
| 20 | `stream_quickstart_sample` | `Source`, `Flow`, `Sink`, `RunnableGraph`, demand-driven delivery, completion/error propagation, `StreamMaterializer::shutdown` | Intro | stream | `docs/src/test/scala/docs/stream/QuickStartDocSpec.scala` |
| 21 | `stream_materializer_attributes_sample` | `StreamMaterializer`, `Attributes` (input buffer, name, inherited config), materialized value composition, fusing / async boundaries | Beginner | stream | `docs/src/test/scala/docs/stream/CompositionDocSpec.scala`, `docs/src/test/scala/docs/stream/StreamBuffersRateSpec.scala` |
| 22 | `stream_custom_graph_stage_sample` | Custom `StageLogic` (`InHandler` / `OutHandler`) transform stages (even filter, running sum), `GraphInterpreter`, `DetacherLogic` | Intermediate | stream | `docs/src/test/scala/docs/stream/customization/CustomLinearProcessingSpec.scala` |
| 23 | `classic_router_pool_group` | Routers (RoundRobin / Random / Broadcast / ScatterGatherFirstCompleted pool & group, SmallestMailbox pool & direct selection, routee management, `Broadcast(PoisonPill)`) | Intermediate | classic | `docs/src/test/scala/docs/routing/RouterDocSpec.scala` |
| 24 | `classic_custom_routing_logic` | Custom `RoutingLogic` (`RedundancyRoutingLogic`) and `CustomRoutee` test | Advanced | classic | `docs/src/test/scala/docs/routing/CustomRouterDocSpec.scala` |
| 25 | `classic_worker_pool` | Worker pool (`Master` with embedded `Router` and automatic replacement on `Terminated`) | Intermediate | classic | `docs/src/test/scala/docs/routing/RouterDocSpec.scala` (`#router-in-actor`) |
| 26 | `classic_mini_rate_limiter` | Mini app: rate limiter (`Limiter` actor with token replenishment, waiting, rejection) | Applied | classic | `docs/src/test/scala/docs/stream/cookbook/RecipeGlobalRateLimit.scala` (`#global-limiter-actor`) |
| 27 | `adaptor_std_hello` | Classic `ActorSystem` on the default `std` runtime with no explicit runtime setup (hello + `ask`) | Intro | classic | None (fraktor extension) |
| 28 | `adaptor_tokio_hello` | Classic `ActorSystem::create_with_setup` with `TokioRuntimeSetup` (hello + `.await` on `ask` in `#[tokio::main] async fn main`, `--features tokio`) | Intro | classic | None (fraktor extension) |
| 29 | `typed_fsm_buncher` | Behavior-switching FSM (`Buncher`, explicit `Flush`) | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FSMDocSpec.scala` (`#simple-events`, `#simple-state`, `#storing-state`) |
| 30 | `typed_stash_buffer` | `Behaviors::with_stash`, `StashBuffer::stash` / `unstash_all` (`DataAccess`) | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StashDocSpec.scala` (`#stashing`) |
| 31 | `typed_lifecycle_watch` | Lifecycle (`Behaviors::stopped`, `stop`, `watch`, `watch_with`, `Terminated` / `PostStop`) | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/GracefulStopDocSpec.scala` (`#master-actor`, `#worker-actor`, `#master-actor-watch`, `#master-actor-watchWith`) |
| 32 | `typed_behavior_interceptor` | Partial handler composition with `Behaviors::intercept` and `BehaviorInterceptor` | Applied | typed | None (fraktor extension) |
| 33 | `typed_mini_chatroom` | Mini app: chat room (`ChatRoom`, `Session`, `Gabbler`, `Main`) | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala` (`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`, `#chatroom-main`) |
| 34 | `typed_mini_bank_account` | Mini app: bank account (in-memory open, deposit, withdraw, insufficient-funds rejection, query, close) | Intermediate | typed | None (fraktor extension) |
| 35 | `typed_iot_tutorial` | IoT tutorial (hierarchy, `IotSupervisor`, `Device`, `DeviceGroup`, `DeviceManager`, `DeviceGroupQuery`) | Applied | typed | `docs/src/test/scala/typed/tutorial_1/`–`tutorial_5/` |
| 36 | `custom_port_minimal` | Custom `fraktor-actor-port` implementation (virtual clock, manual drive loop) | Intermediate | port / extension | None (fraktor extension) |
| 37 | `no_std_minimal` (integration test) | `no_std` + `alloc`-only embedded build (`thumbv7em-none-eabihf`) | Intermediate | no_std / extension | None (fraktor extension) |
| 38 | `typed_adapted_response` | Adapting start, progress, and completion messages via `message_adapter` and replying to the requester | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#adapted-response`) |
| 39 | `typed_actor_ask` | Adapting responses into self-messages with `ActorContext::ask` while preserving request IDs | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#actor-ask`) |
| 40 | `typed_actor_ask_with_status` | Extracting success values and rejection reasons from `StatusReply` via `ActorContext::ask_with_status` | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#actor-ask-with-status`) |
| 41 | `typed_supervision_strategies` | Comparing `restart` vs `resume` state after failure, per-error-type supervision, and restart limits | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala` (`#restart`, `#resume`, `#restart-limit`, `#multiple`, `#wrap`, `#top-level`) |
| 42 | `typed_supervision_lifecycle` | Comparing stop-children vs keep-children on restart and observing `PreRestart` and `PostStop` signals | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala` (`#restart-stop-children`, `#restart-keep-children`, `#restart-PreRestart-signal`) |
| 43 | `typed_supervision_backoff` | Verifying increasing restart delays with `restart_with_backoff` on a local actor | Intermediate | typed | `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/SingletonCompileOnlySpec.scala` (`#backoff` supervision strategy) |
| 44 | `typed_supervision_bubbling` | Unhandled `Terminated` bubbling `DeathPactError` up the hierarchy until the top-level actor restarts | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FaultToleranceDocSpec.scala` (`#bubbling-example`) |
| 45 | `typed_timer_buncher` | Starting a single-shot timer on the first message and flushing a batch on timeout or max size | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#timer`) |
| 46 | `typed_tail_chopping` | Querying fallback targets on delay and returning the first reply or final timeout | Applied | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/TailChopping.scala` (`#behavior`) |
| 47 | `typed_mini_rate_limiter` | Replenishing permits one-by-one on a fixed-delay timer, granting in FIFO wait order, and rejecting when the queue is full | Intermediate | typed | None (fraktor extension) |
| 48 | `typed_logging` | Verifying `ActorContext::log()` output with `LoggingTestKit`, plus logger names, placeholders, `Behaviors::log_messages`, `Behaviors::with_mdc`, `ActorTags`, and combined match criteria | Beginner | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/LoggingDocExamples.scala` (`#context-log`, `#test-logging`, `#logger-name`, `#info2`, `#infoN`, `#logMessages`, `#withMdc`, `#tags`, `#test-logging-criteria`) |
| 49 | `typed_mailbox_selection` | Selecting child mailboxes by capacity or config name via `spawn_with_props`, together with a dispatcher, and printing received messages | Beginner | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/MailboxDocSpec.scala` (`#select-mailbox`, `#interoperability-with-dispatcher`) |
| 50 | `typed_dispatcher_selection` | Selecting child dispatchers (implicit default, explicit default, same as parent, named config), plus a same-as-parent child with a configured mailbox, and comparing worker execution | Beginner | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/DispatchersDocSpec.scala` (`#spawn-dispatcher`, `#interoperability-with-mailbox`) |
| 51 | `classic_consistent_hashing_router` | Sharding a cache across a consistent-hashing pool using `ConsistentHashable`, hash mapping, and `ConsistentHashableEnvelope` | Intermediate | classic | `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala` (`#cache-actor`, `#consistent-hashing-router`) |
| 52 | `classic_graceful_stop` | Stopping a coordinator with `graceful_stop_with` and a custom `Shutdown` message; coordinator watches the worker, sends `PoisonPill`, switches behavior via `change_behavior` to reject new work, and stops on `Terminated` | Intermediate | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#gracefulStop-actor`, `#gracefulStop`) |
| 53 | `classic_backoff_supervisor` | Restarting stopped or failed children with exponential backoff using `BackoffSupervisor` and `BackoffOpts` (`on_stop` / `on_failure`, manual/auto reset, and custom supervision strategy) | Intermediate | classic | `docs/src/test/scala/docs/pattern/BackoffSupervisorDocSpec.scala` (`#backoff-stop`, `#backoff-fail`, `#backoff-custom-stop`, `#backoff-custom-fail`) |
| 54 | `typed_per_session_child` | Spawning an anonymous per-session child per request (`spawn_anonymous`) to collect `Keys` and `Wallet` replies and stop once complete | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#per-session-child`) |
| 55 | `typed_pipe_to_self` | Piping asynchronous `Future` results back into actor state with `ActorContext::pipe_to_self` while bounding concurrent in-flight operations | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#pipeToSelf`) |
| 56 | `typed_receptionist` | Typed service discovery with `Receptionist` (`Register`, `Subscribe`, `Find` via `message_adapter`, and `Deregister`) | Intermediate | typed | `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/ReceptionistExample.scala` (`#ping-service`, `#pinger`, `#pinger-guardian`, `#find`, `#deregister`) |
| 57 | `typed_event_stream` | Typed `EventStream` listeners for `DeadLetter` and the `AllDeadLetters` superclass channel (`DeadLetter`, `Dropped`, `SuppressedDeadLetter`, `UnhandledMessage`) | Intermediate | typed | `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamDocSpec.scala` (`#listen-to-dead-letters`, `#listen-to-super-class`) |
| 58 | `typed_routers` | Typed `Routers` (`Routers::pool`, `PoolRouter::with_broadcast_predicate`, `Routers::group` with `Receptionist`, round-robin, consistent-hashing, and random routing strategies, routees on the blocking dispatcher via `PoolRouter::with_routee_props`, and a consistent-hashing group) | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/RouterSpec.scala` (`#routee`, `#pool`, `#broadcast`, `#group`, `#strategy`, `#pool-dispatcher`, `#consistent-hashing`) |
| 59 | `typed_aggregator` | Generic `aggregator` collecting replies from multiple actors via `message_adapter` and returning partial results on `ActorContext::set_receive_timeout`, and a hotel customer using it with two hotel protocols | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/Aggregator.scala` (`#behavior`), `AggregatorSpec.scala` (`#usage`) |
| 60 | `classic_pipe_to` | Use `AskFuture::pipe_to` to route storage results to the original caller and limit concurrent updates to ten | Intermediate | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#pipeToSelf`), `actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala` |
| 61 | `classic_dispatcher_selection` | Selecting a classic child's dispatcher with `Props::with_dispatcher` (implicit default, explicit `DEFAULT_DISPATCHER_ID`, named dispatcher) and comparing worker threads; a child without a name stays on the default dispatcher even when its parent runs elsewhere | Beginner | classic | `docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala` (`#defining-dispatcher-in-code`) |
| 62 | `classic_mailbox_selection` | Selecting a named bounded mailbox for a classic child with `Props::with_mailbox` and printing the numbers each child receives | Beginner | classic | `docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala` (`#defining-mailbox-in-code`) |
| 63 | `classic_logging` | Logging at DEBUG, INFO and WARNING from a classic actor through `Props::diagnostic` and checking the events with `EventFilter` and `FraktorSpec::intercept` | Beginner | classic | `docs/src/test/scala/docs/event/LoggingDocSpec.scala` (`#my-actor`) |
| 64 | `classic_aggregator` | Collect hotel quotes in price order. Return the available quotes after a receive timeout if a hotel stays silent. | Intermediate | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/Aggregator.scala` (`#behavior`) |
| 65 | `classic_per_session_child` | Spawn a child per request to collect keys and a wallet. The caller can stop waiting while other sessions finish. | Intermediate | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#per-session-child`) |
| 66 | `classic_tail_chopping` | Try a backup when a lookup is slow. Return the first reply or time out if both replicas stay silent. | Intermediate | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/TailChopping.scala` (`#behavior`) |
| 67 | `typed_coordinated_shutdown` | Typed `CoordinatedShutdown` (phase execution, `add_task`, `add_cancellable_task`, `add_actor_termination_task` via `TypedActorRefOps::to_classic`, custom `Reason`, and `ActorSystem::terminate`) | Intermediate | typed | `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala`, `docs/src/test/scala/docs/actor/ActorDocSpec.scala` |
| 68 | `typed_scheduler` | Typed `ActorSystem::scheduler()` and `ActorContext::schedule_once` (one-off message, closure, fixed-delay/fixed-rate periodic, cancel) | Intermediate | typed | `docs/src/test/scala/docs/actor/SchedulerDocSpec.scala` (`#schedule-one-off-message`, `#schedule-one-off-thunk`, `#schedule-recurring`) |
| 69 | `typed_graceful_stop` | Stopping a typed coordinator with `graceful_stop_with` and `CoordinatorCommand::Shutdown`; coordinator watches its worker, stops it via `ActorContext::stop`, switches behavior to reject new jobs, and returns `Behaviors::stopped` on `Signal::Terminated` | Intermediate | typed | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#gracefulStop-actor`, `#gracefulStop`) |
| 70 | `typed_receive_timeout` | Typed `ActorContext::set_receive_timeout` and `ActorContext::cancel_receive_timeout` (initial timeout, update, message reset, and cancellation) | Basic | typed | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#receive-timeout`) |
| 71 | `classic_mini_bank_account` | Mini app: bank account (in-memory open, deposit, withdraw, overdraft/overflow rejection, query, close) | Intermediate | classic | None (fraktor extension) |
| 72 | `classic_mini_chatroom` | Mini app: chat room (`ChatRoom`, `Session`, `Gabbler` with session validation and broadcast) | Intermediate | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala` (`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`, `#chatroom-main`) |
| 73 | `classic_iot_tutorial` | IoT tutorial (hierarchy, `IotSupervisor`, `Device`, `DeviceGroup`, `DeviceManager`, `DeviceGroupQuery`) | Applied | classic | `docs/src/test/scala/docs/tutorial_1/`–`tutorial_5/` |
| 74 | `typed_standalone_ask` | Requesting a typed reply from outside the actor system with standalone `AskPattern::ask` and handling granted and rejected responses, then sending a request whose reply goes to `ignore_ref` | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#standalone-ask`, `#standalone-ask-fail-future`, `#ignore-reply`) |
| 75 | `typed_standalone_ask_with_status` | Unwrapping successful `StatusReply` payloads and handling `ErrorMessage` rejections from outside the actor system with standalone `AskPattern::ask_with_status` | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#standalone-ask-with-status`, `#standalone-ask-with-status-fail-future`) |
| 76 | `typed_pubsub_topic` | Typed pub-sub `Topic` (`Topic::create`, `Topic::subscribe`, `Topic::unsubscribe`, `Topic::publish`, `Topic::get_topic_stats`, and cross-instance broadcast via `Receptionist`) | Intermediate | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/pubsub/PubSubExample.scala` (`#start-topic`, `#subscribe`, `#publish`) |
| 77 | `remote_testkit_multi_node` | Deterministic multi-node remoting with `fraktor-remote-testkit` (`FakeClock`, `FakeTimer`, `FakeTransport`), simulated partitions, message drops, and timer-driven handshake recovery | Intermediate | remote | None (fraktor extension) |
| 78 | `remote_serializer_and_envelope` | Custom `RemoteSerializerPort` registry (JSON and compact binary), `InboundEnvelope` header inspection, outbound serialization-error drop counting, and loopback TCP (`127.0.0.1:0`) Artery round-trip via `StdRemoteBundle` | Intermediate | remote | None (fraktor extension) |
| 79 | `remote_diagnostics_and_quarantine` | Deterministic `PhiAccrualFailureDetector` and `RemoteDeathWatch` node-loss detection, hard vs. harmless `QuarantineAssociation` gating, `RecordingFlightRecorder`, and `RollingEventLog` diagnostics | Intermediate | remote | None (fraktor extension) |
| 80 | `remote_ping_pong` | Two-node Artery TCP ping-pong between two classic `ActorSystem`s bound to ephemeral `127.0.0.1:0` ports (`StdRemoteBundle`, `ArteryAssociation`, `ControlConnection`, `InboundConnection`) | Intermediate | remote | None (fraktor extension) |
| 81 | `remote_actor_selection` | Protobuf `SelectionEnvelope` transport over Artery TCP, `ActorSelectionQueueDistributor` outbound/inbound lane hashing from TCP wire bytes, and cross-node `Identify` / `ActorIdentity` resolution | Intermediate | remote | None (fraktor extension) |
| 82 | `remote_association_lifecycle` | Artery TCP association establishment, TCP-backed `RemoteDeathWatch` heartbeats with deterministic `ManualClock` `PhiAccrualFailureDetector`, quarantine enforcement, replacement-TCP peer reincarnation, and transport-event-driven `ArteryTransportShutdown` | Intermediate | remote | None (fraktor extension) |
| 83 | `edge_gateway_lifecycle` | Hub-and-spoke edge gateway with two devices: registration, forwarding by `EdgeActorId`, messages kept on both ends while a device is offline, reconnect after the backoff delay, and undelivered messages at shutdown (`EdgeClientBridge`, `EdgeGatewaySession`, custom `EdgeLinkPort`) | Intermediate | edge | None (fraktor extension) |
| 84 | `coordination_lease_lifecycle` | Lease lifecycle with `CoordinationSetup`, `LeaseProvider::get_lease`, and an in-memory `Lease`: acquire, mutual exclusion between two owners, `check_lease`, release, takeover, and the lease-lost callback | Basic | coordination | `docs/src/test/scala/docs/coordination/LeaseDocSpec.scala` (`#lease-example`, `#lease-usage`, `#lost-callback`) |
| 85 | `stream_linear_operators_cookbook` | Linear operators (`map`, `filter`, `fold`, `grouped`, `scan`, `mapConcat`, `take`) and value sinks (`Sink.fold`, `Sink.seq`, `Sink.foreach`) on the actors of an actor system | Beginner | stream | `docs/src/test/scala/docs/stream/operators/Map.scala` (`#map`), `docs/src/test/scala/docs/stream/operators/sourceorflow/Filter.scala` (`#filter`), `docs/src/test/scala/docs/stream/operators/sourceorflow/Fold.scala` (`#histogram`, `#fold`), `docs/src/test/scala/docs/stream/operators/sourceorflow/Grouped.scala` (`#grouped`), `docs/src/test/scala/docs/stream/operators/sourceorflow/Scan.scala` (`#scan`), `docs/src/test/scala/docs/stream/operators/sourceorflow/MapConcat.scala` (`#map-concat`), `docs/src/test/scala/docs/stream/operators/sourceorflow/Take.scala` (`#take`), `docs/src/test/scala/docs/stream/operators/sink/Fold.scala` (`#fold`), `docs/src/test/scala/docs/stream/operators/sink/Collection.scala` (`#collection`) |
| 86 | `stream_supervision_error_handling` | Stream failures: default stop, `Resume` and `Restart` with a `SupervisionDecider` for a graph or one section, `recover`, and `recoverWithRetries` | Intermediate | stream | `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala` (`#stop`, `#resume`, `#resume-section`, `#restart-section`, `#recover`, `#recoverWithRetries`) |
| 87 | `stream_graph_dsl` | `GraphDsl` fan-out (`Broadcast`) and fan-in (`Merge`), one flow used twice with two materialized values, and the error for a port that is left open | Beginner | stream | `docs/src/test/scala/docs/stream/GraphDSLDocSpec.scala` (`#simple-graph-dsl`, `#graph-dsl-reusing-a-flow`, `#simple-graph`) |
| 88 | `stream_kill_switch_hub` | `KillSwitches::single` / `KillSwitches::shared` with `shutdown` and `abort`, `MergeHub` producers attached to a running consumer, `BroadcastHub` consumers attached to a running producer, and both hubs joined to a publish-subscribe channel | Intermediate | stream | `docs/src/test/scala/docs/stream/KillSwitchDocSpec.scala` (`#unique-shutdown`, `#unique-abort`, `#shared-shutdown`, `#shared-abort`), `docs/src/test/scala/docs/stream/HubsDocSpec.scala` (`#merge-hub`, `#broadcast-hub`, `#pub-sub-1`, `#pub-sub-2`) |
| 89 | `stream_io_framing_compression` | Lines from chunked bytes with `Framing::delimiter`, gzip and deflate round trips with `Compression`, a gzip file written and read with `FileIO`, and the failures of a line that is too long and of input that is not gzip data | Beginner | stream | `docs/src/test/scala/docs/stream/cookbook/RecipeParseLines.scala` (`#parse-lines`), `docs/src/test/scala/docs/stream/cookbook/RecipeDecompress.scala` (`#decompress-gzip`), `docs/src/test/scala/docs/stream/io/StreamFileDocSpec.scala` (`#file-source`, `#file-sink`) |
| 90 | `stream_tcp_echo` | TCP echo server and client on a free loopback port (`TcpConnectionStage` joined with an echo flow, framing on both sides, half-close, and a line that is too long). The example opens the sockets itself, as `fraktor-stream` has no `Tcp.bind` or `Tcp.outgoingConnection` yet | Intermediate | stream | `docs/src/test/scala/docs/stream/io/StreamTcpDocSpec.scala` (`#echo-server-simple-handle`) |
| 91 | `stream_typed_interop` | Typed actors and streams with `fraktor-stream-typed`: `ActorSource` and `ActorSink` with and without acknowledgements, `ActorFlow::ask` / `ask_with_status`, and `PubSub` over a typed `Topic` | Intermediate | stream | `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala` (`#actor-source-ref`, `#actor-source-with-backpressure`, `#actor-sink-ref`, `#actor-sink-ref-with-backpressure`), `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala` (`#ask-actor`, `#ask`), `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala` |
| 92 | `persistence_event_sourced_typed` | Event-sourced shopping cart (`EventSourcedBehavior`): replies after the journal stores the event, a snapshot every 3 events, and recovery from the snapshot and the later events in a new actor | Intermediate | persistence | `persistence-typed/src/test/scala/docs/org/apache/pekko/persistence/typed/BasicPersistentBehaviorCompileOnly.scala` (`#behavior`, `#recovery`, `#snapshottingPredicate`) |
| 93 | `persistence_durable_state_typed` | Durable state stock entry (`DurableStateBehavior`): write, update, and delete with a growing revision, and recovery of the state and the revision in a new actor | Intermediate | persistence | `persistence-typed/src/test/scala/docs/org/apache/pekko/persistence/typed/DurableStatePersistentBehaviorCompileOnly.scala` (`#behavior`, `#command-handler`) |
| 94 | `typed_consistent_hashing_router` | Splitting a typed cache over the routees chosen by the key's consistent hash, with one function for the hash key of every command (`PoolRouter::with_consistent_hashing_routing`) | Intermediate | typed | `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala` (`#cache-actor`, `#consistent-hashing-router`) |
| 95 | `typed_hotswap_become` | Typed HotSwap by returning the next `Behavior`, and keeping the previous `Behavior` as a value instead of `push_behavior` / `pop_behavior` | Basic | typed | `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#hot-swap-actor`, `#swapper`) |
| 96 | `stream_typed_actor_flow_ask` | `ActorFlow`: `ask` with an actor that answers in reverse order, `ask_with_context`, `ask_with_status` that fails on a refusal, and `ask_with_status_and_context` that skips refusals with a resuming strategy | Intermediate | stream | `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala` (`#ask-actor`, `#ask`) |
| 97 | `stream_typed_actor_source_backpressure` | `ActorSource::actor_ref` with completion, failure, and two overflow strategies, and `ActorSource::actor_ref_with_backpressure` with a feeder that sends as fast as the consumer asks and notices a cancellation | Intermediate | stream | `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala` (`#actor-source-ref`, `#actor-source-with-backpressure`) |
| 98 | `stream_typed_actor_sink_ack` | `ActorSink::actor_ref`, and `ActorSink::actor_ref_with_backpressure` with a stateful writer that holds an acknowledgement back until its batch is stored | Intermediate | stream | `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala` (`#actor-sink-ref`, `#actor-sink-ref-with-backpressure`) |
| 99 | `stream_typed_pubsub_materializer` | `PubSub::source` and `PubSub::sink` over a typed `Topic`, on the system and the actor materializer of `StreamTypedBundle`, and what happens to the streams when each one ends | Intermediate | stream | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala`, `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala` |
| 100 | `typed_adaptor_std_hello` | Typed `ActorSystem` on the default `std` runtime with `typed_adaptor_greeter` and no explicit runtime setup (hello + `AskPattern::ask` + `when_terminated`) | Intro | typed | None (fraktor extension) |
| 101 | `typed_adaptor_tokio_hello` | Typed `ActorSystem::create_with_setup` with `TokioRuntimeSetup` running the same `typed_adaptor_greeter` guardian (hello + `.await` on `AskPattern::ask` and `when_terminated` in `#[tokio::main] async fn main`, `--features tokio`) | Intro | typed | None (fraktor extension) |

### Test Examples (`examples/tests/`)

- `typed_sync_testing`: Synchronous testing with `BehaviorTestKit` / `TestInbox` (upstream: `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala`).
- `typed_async_testing`: Asynchronous testing with `ActorTestKit` / `TestProbe` (upstream: `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/AsyncTestingExampleSpec.scala`).
- `typed_timer_patterns`: Launches the three timer actors above under `ActorTestKit` and verifies real timer firing and responses (`cargo test -p fraktor-examples --test integration typed_timer_patterns`).
- `typed_logging`: Runs the logging example actors in a real `ActorSystem` and verifies the INFO logs, the logger name set in setup, `info2` and `info_n` placeholders, TRACE logs from `log_messages`, static and per-message MDC entries, the `pekkoTags` entry of a tagged child, and two non-ASCII rejections matched by cause, regex, marker, and count while ASCII input logs none (`cargo test -p fraktor-examples --test integration typed_logging`).
- `typed_mailbox_selection`: Launches the same parent-child hierarchy, sends 3 messages before each child starts processing, and verifies that the capacity-2 child receives `[1, 2]` while the named capacity-1 child receives `[1]`, with the default dispatcher also selected for both (`cargo test -p fraktor-examples --test integration typed_mailbox_selection`).
- `typed_dispatcher_selection`: Sends messages to the same parent-child hierarchy and verifies which worker handled each child reply against the default dispatcher task and parent reply. A same-as-parent child with the capacity-1 `your-mailbox` runs on the parent's single worker and receives `[1]` of `[1, 2, 3]` sent while the parent holds that worker, then `[4]` (`cargo test -p fraktor-examples --test integration typed_dispatcher_selection`).
- `classic_consistent_hashing_router`: Launches the same pool, inserts 40 keys via `ConsistentHashableEnvelope`, reads all 40 with `Get`, evicts half with `Evict`, and verifies only evicted keys return `None` (`cargo test -p fraktor-examples --test integration classic_consistent_hashing_router`).
- `classic_graceful_stop`: Launches the same coordinator and verifies that work before `Shutdown` is not rejected, two jobs arriving after `Shutdown` are both rejected, and `graceful_stop_with` returns `true` once worker and coordinator stop (`cargo test -p fraktor-examples --test integration classic_graceful_stop`).
- `classic_backoff_supervisor`: Launches the same four `BackoffSupervisor` configurations and verifies forwarding, delayed child recreation (absent before 3s, recreated by 3.6s) for `on_stop` and `on_failure`, manual reset and 10s auto reset, and `Kill` escalation under `#backoff-custom-fail` versus non-escalation under `#backoff-fail` (`cargo test -p fraktor-examples --test integration classic_backoff_supervisor`).
- `typed_per_session_child_test`: Runs `home` and `prepare_to_leave_home` under `ActorTestKit`, verifying reply assembly in both `Keys`-first and `Wallet`-first arrival orders, repeated anonymous sessions, and child self-termination (`cargo test -p fraktor-examples --test typed_per_session_child_test`).
- `typed_pipe_to_self_test`: Runs `customer_repository` under `ActorTestKit`, verifying `UpdateSuccess`, `UpdateFailure`, rejection at `MAX_OPERATIONS_IN_PROGRESS` (10), and recovery once an in-flight future completes (`cargo test -p fraktor-examples --test typed_pipe_to_self_test`).
- `typed_receptionist_test`: Launches the same `guardian`, `ping_responder`, `pinger`, and `ping_coordinator` actors under `ActorTestKit` and verifies `Subscribe`, `Find` via `message_adapter`, and `Deregister` updates (`cargo test -p fraktor-examples --test typed_receptionist_test`).
- `typed_event_stream_test`: Launches the same `dead_letter_listener`, `all_dead_letter_listener`, and `unhandled_worker` actors under `ActorTestKit` and verifies typed payload unwrapping for `DeadLetter`, `Dropped`, `SuppressedDeadLetter`, and `UnhandledMessage` (`cargo test -p fraktor-examples --test typed_event_stream_test`).
- `typed_routers_test`: Launches the same `log_pool`, `broadcast_pool`, `group_router`, `round_robin_group_router`, `consistent_hashing_pool`, `random_pool`, `blocking_pool`, and `consistent_hashing_group` builders under `ActorTestKit` and verifies round-robin distribution, broadcast delivery, `Receptionist` group routing, consistent-hashing affinity for pools and groups, and routees running on the blocking dispatcher threads (`cargo test -p fraktor-examples --test typed_routers_test`).
- `typed_aggregator_test`: Runs `aggregator` and `aggregate_quotes` under `ActorTestKit`, verifying full reply aggregation, waiting until `expected_replies` arrive, partial and empty aggregation on `set_receive_timeout`, zero `expected_replies` aggregating every reply received before the receive timeout, and aggregator self-termination. `hotel_customer` logs the cheapest offer across a quote hotel and a price hotel, the offer that arrived before the timeout, or `N/A` (`cargo test -p fraktor-examples --test typed_aggregator_test`).
- `classic_dispatcher_selection`: Runs the same parent and children with a one-thread pool per dispatcher and verifies that the implicit-default and explicit-default children run on the system default worker while the `my-dispatcher` child runs on the parent's worker (`cargo test -p fraktor-examples --test integration classic_dispatcher_selection`).
- `classic_mailbox_selection`: Launches the same parent, sends 3 numbers to each child before either child runs, and verifies that the default-mailbox child receives `[1, 2, 3]` while the child on the named capacity-1 mailbox receives `[1]` (`cargo test -p fraktor-examples --test integration classic_mailbox_selection`).
- `classic_logging`: Creates the same actor under `FraktorSpec` and intercepts its DEBUG `Starting`, INFO `Received test`, and WARNING `Received unknown message: <text>` events with `EventFilter` (`cargo test -p fraktor-examples --test integration classic_logging`).
- `typed_coordinated_shutdown`: Runs phase tasks, cancels a cancellable task, stops a typed worker via `add_actor_termination_task`, checks custom `Reason` and `ActorSystem::terminate`, and verifies unknown-phase and empty-name rejections (`cargo test -p fraktor-examples --test integration typed_coordinated_shutdown`).
- `typed_scheduler`: Exercises `ActorContext::schedule_once`, `Scheduler::schedule_with_fixed_delay`, `Scheduler::schedule_at_fixed_rate`, cancellation, and negative controls for zero period and post-shutdown scheduling (`cargo test -p fraktor-examples --test integration typed_scheduler`).
- `typed_graceful_stop`: Verifies job forwarding before `Shutdown`, rejection of late jobs during shutdown, worker-before-coordinator termination, and `AskError::AskTimedOut` when an actor ignores `Shutdown` (`cargo test -p fraktor-examples --test integration typed_graceful_stop`).
- `typed_receive_timeout`: Verifies initial timeout setup, timeout update on `Hello`, reset on `Ping`, firing and cancellation on `IdleTimeout`, and stale `ReceiveTimeout` discard after `cancel_receive_timeout` (`cargo test -p fraktor-examples --test integration typed_receive_timeout`).
- `typed_standalone_ask_test`: Runs `cookie_fabric` and `cookie_fabric_with_status` under `ActorTestKit`, verifying standalone `AskPattern::ask` and `AskPattern::ask_with_status` success replies with threshold rejections (`>= 5`) and `AskError::AskTimedOut` on silent actors as negative controls, plus a reply sent to `ignore_ref` that publishes no dead letter (`cargo test -p fraktor-examples --test typed_standalone_ask_test`).
- `typed_pubsub_topic_test`: Launches the same `topic_behavior` and `subscriber` actors under `ActorTestKit` and verifies local multi-subscriber delivery, cross-instance peer broadcast, topic isolation, and `Topic::unsubscribe` (`cargo test -p fraktor-examples --test typed_pubsub_topic_test`).
- `typed_manual_time_test`: Runs `single_tick_actor`, `repeated_tick_actor`, and `replaceable_timer_actor` under `ActorTestKit` with `ManualTime::config()` and verifies single-shot ticks, fixed-delay repeated ticks, and stale queued tick discard on timer replacement (upstream: `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimerExampleSpec.scala`, `cargo test -p fraktor-examples --test typed_manual_time_test`).
- `typed_actor_ask_test`: Runs `hal` and `dave` under `ActorTestKit` and verifies that both `ActorContext::ask` replies are adapted with only the second carrying request ID `1`, and that asks to a silent HAL time out into `Request failed` (`cargo test -p fraktor-examples --test integration typed_actor_ask_test`).
- `typed_actor_ask_with_status_test`: Runs `hal` and `dave` under `ActorTestKit` and verifies that `ActorContext::ask_with_status` turns a success into its payload, an `ErrorMessage` into `Request denied: <reason>`, and a timeout into `Request failed: <error>` rather than a denial (`cargo test -p fraktor-examples --test integration typed_actor_ask_with_status_test`).
- `typed_adapted_response_test`: Runs `backend` and `frontend` under `ActorTestKit` and verifies that each translation reaches its own requester, that the adapted start, progress, and completion reports are logged by job ID, and that a second completion for a finished job is not delivered (`cargo test -p fraktor-examples --test integration typed_adapted_response_test`).
- `typed_supervision_strategies_test`: Runs the counter under `ActorTestKit` and verifies that restart resets the count to `1`, resume keeps it, a negative increment stops the restarting counter, and the restart limit stops the counter on its third failure (`cargo test -p fraktor-examples --test integration typed_supervision_strategies_test`).
- `typed_supervision_lifecycle_test`: Runs both parents under `ActorTestKit` and verifies `PreRestart` and `PostStop`, that a child created inside the supervisor is stopped and replaced on restart, and that a child created outside it keeps its identity and count (`cargo test -p fraktor-examples --test integration typed_supervision_lifecycle_test`).
- `typed_supervision_bubbling_test`: Runs `boss` under `ActorTestKit` and verifies that a worker failure reaches the boss as `DeathPactError` through two watches, that the boss restarts, and that the rebuilt chain answers again (`cargo test -p fraktor-examples --test integration typed_supervision_bubbling_test`).
- `typed_supervision_backoff_test`: Runs `backoff_health_responder` under `ActorTestKit` and verifies that the first restart waits at least the minimum backoff, the second at least twice that, and that the service answers `ready` afterwards (`cargo test -p fraktor-examples --test integration typed_supervision_backoff_test`).
- `remote_testkit_examples`: Verifies deterministic partition/retry/recovery with `fraktor-remote-testkit`, custom `RemoteSerializerPort` error drops and mismatched-manifest rejection, and `PhiAccrualFailureDetector` / `RemoteDeathWatch` / `QuarantineAssociation` / `RecordingFlightRecorder` / `RollingEventLog` diagnostics (`cargo test -p fraktor-examples --test integration remote_testkit_examples`).
- `remote_ping_pong_test`: Binds two Artery TCP listeners on ephemeral `127.0.0.1:0` ports, completes bidirectional handshakes, and verifies ping-pong message exchange and clean socket shutdown (`cargo test -p fraktor-examples --test integration remote_ping_pong_test`).
- `remote_actor_selection_test`: Verifies `SelectionEnvelope` Protobuf round-trip, non-constant `ActorSelectionQueueDistributor` outbound/inbound lane distribution across multiple paths, and two-node Artery TCP `SelectionEnvelope` `Identify` / `ActorIdentity` resolution and delivery (`cargo test -p fraktor-examples --test integration remote_actor_selection_test`).
- `remote_association_lifecycle_test`: Verifies `RemoteDeathWatch` with `PhiAccrualFailureDetector`, `QuarantineAssociation` transitions, `ArteryTransportShutdown` `Terminated` phase convergence, and real TCP quarantine rejection, replacement-peer reincarnation, and transport-driven shutdown (`cargo test -p fraktor-examples --test integration remote_association_lifecycle_test`).
- `edge_gateway_lifecycle_test`: Runs the hub and devices of the example and verifies forwarding in both directions, in-order delivery after a reconnect, the message lost when the hub's queue is full, refusal of an unregistered device, that no message is lost when a send queue is full, a link ends or a message is too large for its target, and the undelivered messages returned at shutdown (`cargo test -p fraktor-examples --test integration edge_gateway_lifecycle_test`).
- `edge_gateway_lifecycle_mbt_test`: Replays walks of the Quint model `crates/edge/kernel/specs/impl/edge_gateway_lifecycle_example_impl.qnt` on the hub and devices of the example, and checks that they differ from each broken model at the rule that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test edge_gateway_lifecycle_mbt_test -- --ignored`).
- `coordination_lease_test`: Looks up in-memory leases through `LeaseProvider` and verifies mutual exclusion, release and takeover by a second owner, that only the holder can release a lease, and that a lost lease is reported once to its holder with the reason (`cargo test -p fraktor-examples --test integration coordination_lease_test`).
- `coordination_lease_mbt_test`: Replays walks of the Quint model `crates/coordination/domain/specs/impl/coordination_lease_example_impl.qnt` on the leases and the coordinator of the example, and checks that they differ from each broken model at the rule that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test coordination_lease_mbt_test -- --ignored`).
- `stream_linear_operators_cookbook_test`: Runs the graphs of the example on a real `ActorSystem` and verifies the elements of each operator and sink, further filter limits, group sizes, and `take` counts, and that a second run materializes a fresh result (`cargo test -p fraktor-examples --test integration stream_linear_operators_cookbook_test`).
- `stream_supervision_error_handling_test`: Runs the graphs of the example on a real `ActorSystem` and verifies the result of each strategy. As negative controls it also runs them with a decider that does not fit, a `recover` function that does not match, and zero attempts (`cargo test -p fraktor-examples --test integration stream_supervision_error_handling_test`).
- `stream_graph_dsl_test`: Runs the same graphs and verifies that both branches reach the `Merge`, that demand limits what is delivered, that the materialized values of both sinks are kept, and that a `Zip` without a downstream is rejected (`cargo test -p fraktor-examples --test integration stream_graph_dsl_test`).
- `stream_kill_switch_hub_test`: Runs the same graphs and verifies that `shutdown` completes and `abort` fails exactly the streams of the switch, that a used `SharedKillSwitch` also ends later streams, that a `MergeHub` outlives a failed producer, that a `BroadcastHub` gives every element to each consumer within its buffer and passes completion and failure on to later ones, that subscribers enter and leave a publish-subscribe channel, and that invalid buffer sizes are rejected (`cargo test -p fraktor-examples --test integration stream_kill_switch_hub_test`).
- `stream_io_framing_compression_test`: Runs the same pipelines and verifies lines across chunk borders, gzip and deflate round trips, and a gzip file. Negative controls are a line over `maximum_frame_length`, an empty delimiter, input that is not compressed, a changed gzip checksum, and a missing file. It also checks that a temporary directory never takes an existing path and is removed when its owner panics (`cargo test -p fraktor-examples --test integration stream_io_framing_compression_test`).
- `stream_tcp_echo_test`: Runs the same echo server and client on a free loopback port and verifies the answers and the end of both sides, including 5,000 lines in order. It also checks that an abort of the socket resets the peer and stays distinct from a graceful close. Negative controls are a line over the maximum length, a client that closes inside a line or at once, and a refused connection (`cargo test -p fraktor-examples --test integration stream_tcp_echo_test`).
- `stream_tcp_echo_mbt_test`: Replays walks of the Quint model `crates/stream/kernel/specs/impl/stream_tcp_echo_example_impl.qnt` on the socket of the example over real loopback connections, and checks that they differ from each broken model at the rule that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_tcp_echo_mbt_test -- --ignored`).
- `stream_typed_interop_test`: Runs the actors and stream blueprints of `stream_typed_interop` under `ActorTestKit` and verifies completion, failure messages, buffer overflow and `DropHead`, an element sent before its acknowledgement, waiting for each `Ack`, ordered replies, ask timeout, a stopped target actor, a `StatusReply` error, unsubscription from a `Topic` on cancellation, and the typed error for `OverflowStrategy::Backpressure` (`cargo test -p fraktor-examples --test integration stream_typed_interop_test`).
- `persistence_event_sourced_typed_test`: Runs the same shopping cart under `ActorTestKit` with the in-memory journal and snapshot store, and verifies recovery in a new actor, recovery from the snapshot alone once the journal is cleared, and that a rejected command stores no event (`cargo test -p fraktor-examples --test integration persistence_event_sourced_typed_test`).
- `persistence_durable_state_typed_test`: Runs the same stock entry under `ActorTestKit` with the in-memory store, and verifies the revisions of writes and deletions, recovery of the state and the revision, and that a failed write gives no reply and keeps the stored state (`cargo test -p fraktor-examples --test integration persistence_durable_state_typed_test`).
- `persistence_examples_mbt_test`: Replays walks of the Quint models `persistence_cart_example_impl.qnt` and `persistence_stock_example_impl.qnt` in `crates/persistence-typed/kernel/specs/impl/` on the cart and the stock entry of the two persistence examples, including restarts and failed writes, and checks that they differ from each broken model at the rule that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test persistence_examples_mbt_test -- --ignored`).
- `typed_consistent_hashing_router_test`: Runs `cache_pool` under `ActorTestKit` and verifies that all 37 stored keys are found, that `Evict` removes only the evicted keys, that a key always reaches the same routee, and that the keys are split over several routees (`cargo test -p fraktor-examples --test integration typed_consistent_hashing_router_test`).
- `typed_consistent_hashing_router_mbt_test`: Replays walks of the Quint model `crates/actor-typed/kernel/specs/boundary/typed_consistent_hashing_cache_example_boundary.qnt` on `cache_pool`, with two keys on one routee and a third on another, and checks that the cache differs from each broken model at the entry or answer that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test typed_consistent_hashing_router_mbt_test -- --ignored`).
- `typed_hotswap_become_test`: Runs `hot_swap` and `swapper` under `ActorTestKit` and verifies that the first command gets no reply, that only a command for the current mood is answered, and that `swapper` returns to the previous behavior after each `Ho` (`cargo test -p fraktor-examples --test integration typed_hotswap_become_test`).
- `typed_hotswap_become_mbt_test`: Replays walks of the Quint model `crates/actor-typed/kernel/specs/boundary/typed_hotswap_example_boundary.qnt` on `hot_swap` and `swapper`, and checks that they differ from each broken model at the reply, mood, or word that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test typed_hotswap_become_mbt_test -- --ignored`).
- `stream_typed_actor_flow_ask_test`: Runs the same actors and flows and verifies the order of the replies for several parallelism values, the limit on questions in flight, the context, the error of a refusal, resuming, the ask timeout, a stopped actor, and that a parallelism below 1 is rejected (`cargo test -p fraktor-examples --test integration stream_typed_actor_flow_ask_test`).
- `stream_typed_actor_flow_ask_mbt_test`: Replays walks of the Quint model `crates/stream-typed/kernel/specs/impl/stream_typed_price_desk_example_impl.qnt` on `price_desk`, which a real stream asks through `quote_flow` while a test probe asks it too, including a completion before the desk has answered, and checks that the desk and its flow differ from each broken model at the answer, price, or end that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_actor_flow_ask_mbt_test -- --ignored`).
- `stream_typed_actor_source_backpressure_test`: Runs the same sources and feeder and verifies completion, failure, both overflow strategies, that the feeder is at most one job ahead of the consumer, cancellation, both completion strategies, and that a job before the acknowledgement fails the stream (`cargo test -p fraktor-examples --test integration stream_typed_actor_source_backpressure_test`).
- `stream_typed_actor_source_backpressure_mbt_test`: Replays walks of the Quint model `crates/stream-typed/kernel/specs/impl/stream_typed_job_feeder_example_impl.qnt` on `job_feeder` with its real stream, including an empty queue, a cancellation, a job that is sent too early, and an acknowledgement after the stop, and checks that the feeder differs from each broken model at the job, report, or stop that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_actor_source_backpressure_mbt_test -- --ignored`).
- `stream_typed_actor_sink_ack_test`: Runs the same sinks and actors and verifies the end messages, that each row waits for the acknowledgement, several batch sizes, rows dropped by a failure, a writer that stops, and a materializer that shuts down (`cargo test -p fraktor-examples --test integration stream_typed_actor_sink_ack_test`).
- `stream_typed_actor_sink_ack_mbt_test`: Replays walks of the Quint model `crates/stream-typed/kernel/specs/impl/stream_typed_row_writer_example_impl.qnt` on `row_writer`, which a real stream feeds through `row_sink`, including a completion and a failure while the writer holds an acknowledgement back, and checks that the writer differs from each broken model at the report or stop that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_actor_sink_ack_mbt_test -- --ignored`).
- `stream_typed_auditor_mbt_test`: Replays walks of the Quint model `crates/stream-typed/kernel/specs/impl/stream_typed_auditor_example_impl.qnt` on `auditor`, which a real stream feeds through `audit_sink`, including a failure, an auditor that stops before its stream, and an entry after the stop, and checks that the auditor differs from each broken model at the report or stop that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_auditor_mbt_test -- --ignored`).
- `stream_typed_pubsub_materializer_test`: Runs the same streams and actor and verifies several subscribers and publishers, the two newest headlines for a slow reader, that closing the desk aborts only its own stream, that the topic loses its subscribers on shutdown, and a materializer that is refused (`cargo test -p fraktor-examples --test integration stream_typed_pubsub_materializer_test`).
- `stream_typed_pubsub_materializer_mbt_test`: Replays walks of the Quint model `crates/stream-typed/kernel/specs/impl/stream_typed_news_desk_example_impl.qnt` on `news_desk`, which reads a real topic next to a stream of the system materializer, including both ways in which the desk cannot start, and checks that the desk differs from each broken model at the report, stream, or subscription that it breaks (`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_pubsub_materializer_mbt_test -- --ignored`).

Integration-test-style examples can be run individually (for example `cargo test -p fraktor-examples --test integration classic_testkit_guide`).
Append new examples in sequential order at the end of the index.
For examples without an upstream Pekko counterpart, write "None (fraktor extension)".
