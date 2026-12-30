# Examples

English | [日本語](examples.ja.md)

The `fraktor-examples` workspace crate (`examples/`) provides runnable examples covering typed and classic actors, reactive streams, Artery remoting, execution adaptors, and custom ports. The `no_std` library checks and integration tests follow the tables.

## How to run examples

Run any binary example by name:

```sh
cargo run -p fraktor-examples --example <example-name>
```

Run Tokio adaptor examples with the `tokio` feature enabled:

```sh
cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio
cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio
```

Filter a module in the shared integration harness or run a standalone test target:

```sh
cargo test -p fraktor-examples --test integration typed_sync_testing::
cargo test -p fraktor-examples --test typed_aggregator_test
```

Verify all example outputs against their recorded `examples/expected/**/*.out` baselines:

```sh
cargo test -p fraktor-examples
```

## Typed actor examples

| Example | Topic | Level |
| :--- | :--- | :--- |
| `typed_intro_hello_world` | `HelloWorld`, `HelloWorldBot`, and `HelloWorldMain` with `Behaviors::setup` and `ActorSystem` | Intro |
| `typed_request_response` | Fire-and-forget and `reply_to` request-response with `message_adapter` | Intro |
| `typed_style_guide` | Enum protocols, public vs private messages, factories, functional style | Beginner |
| `typed_logging` | Verifying `ActorContext::log().info` output with `LoggingTestKit` | Beginner |
| `typed_mailbox_selection` | Selecting child mailboxes by capacity or config name via `spawn_with_props` | Beginner |
| `typed_dispatcher_selection` | Selecting child dispatchers (default, same as parent, named config) | Beginner |
| `typed_adapted_response` | Adapting start, progress, and completion messages with `message_adapter` | Intermediate |
| `typed_actor_ask` | Adapting responses into self-messages with `ActorContext::ask` | Intermediate |
| `typed_actor_ask_with_status` | Handling `StatusReply` results via `ActorContext::ask_with_status` | Intermediate |
| `typed_standalone_ask` | Asking from outside the actor system with `AskPattern::ask`, and discarding replies with `ignore_ref` | Intermediate |
| `typed_standalone_ask_with_status` | Handling `StatusReply` results from outside the actor system with `AskPattern::ask_with_status` | Intermediate |
| `typed_pubsub_topic` | Publishing to and subscribing to a typed `Topic` | Intermediate |
| `typed_lifecycle_watch` | `Behaviors::stopped`, `stop`, `watch`, `watch_with`, `Terminated`, `PostStop` | Intermediate |
| `typed_supervision_strategies` | `restart` vs `resume`, per-error-type strategies, restart limits | Intermediate |
| `typed_supervision_lifecycle` | Stop-children vs keep-children on restart, `PreRestart` and `PostStop` | Intermediate |
| `typed_supervision_backoff` | Exponential restart delays with `restart_with_backoff` | Intermediate |
| `typed_supervision_bubbling` | Unhandled `Terminated` bubbling `DeathPactException` up the hierarchy | Intermediate |
| `typed_fsm_buncher` | Behavior-switching FSM with explicit `Flush` | Intermediate |
| `typed_stash_buffer` | Bounded `StashBuffer` with `Behaviors::with_stash` and `unstash_all` | Intermediate |
| `typed_timer_buncher` | Single-shot timer flushing a batch on timeout or max size | Intermediate |
| `typed_mini_rate_limiter` | Token replenishment on a fixed-delay timer with FIFO waiting | Intermediate |
| `typed_mini_chatroom` | Multi-actor chat room (`ChatRoom`, `Session`, `Gabbler`, `Main`) | Intermediate |
| `typed_mini_bank_account` | In-memory bank account with open, deposit, withdraw, query, and close | Intermediate |
| `typed_behavior_interceptor` | Partial handler composition with `Behaviors::intercept` and `BehaviorInterceptor` | Applied |
| `typed_tail_chopping` | Querying fallback targets on delay and returning the first reply or timeout | Applied |
| `typed_aggregator` | Collect replies until a deadline | Applied |
| `typed_event_stream` | Subscribe to dead letters | Applied |
| `typed_per_session_child` | Spawn a child for each request | Applied |
| `typed_pipe_to_self` | Handle future results as messages | Applied |
| `typed_receptionist` | Register services and subscribe to listings | Applied |
| `typed_routers` | Route messages through pools and groups | Applied |
| `typed_iot_tutorial` | Multi-level IoT hierarchy (`IotSupervisor`, `Device`, `DeviceGroup`, `DeviceManager`, `DeviceGroupQuery`) | Applied |
| `typed_scheduler` | Schedule a message with `ActorContext::schedule_once` | Applied |
| `typed_receive_timeout` | Set and cancel a receive timeout | Applied |
| `typed_graceful_stop` | Wait for a worker to terminate before stopping its parent | Applied |
| `typed_coordinated_shutdown` | Register cancellable shutdown tasks | Applied |

## Classic actor examples

| Example | Topic | Level |
| :--- | :--- | :--- |
| `smoke_hello` | Minimal classic `ActorSystem` start, send/receive, and shutdown | Intro |
| `classic_01_hello` | Actor creation, `Props`, `actor_of`, and `tell` | Intro |
| `classic_02_request_response_ask` | `sender` reply, `forward`, `ask_with_timeout`, `pipe_to`, `StatusReply` | Beginner |
| `classic_03_selection_identify` | `ActorSelection`, wildcards, `Identify` and `ActorIdentity` | Beginner |
| `classic_lifecycle_stop_watch` | Lifecycle hooks, `stop`, `PoisonPill`, `Kill`, `watch` and `Terminated` | Basic |
| `classic_hotswap_become` | HotSwap (`change_behavior`, `push_behavior`, `pop_behavior`) | Basic |
| `classic_stash_protocol` | `stash` and `unstash_all` with a behavior stack | Basic |
| `classic_receive_timeout` | `ReceiveTimeout` and `NotInfluenceReceiveTimeout` | Basic |
| `classic_supervision_strategies` | `OneForOneStrategy` and `AllForOneStrategy`, directives, escalation | Intermediate |
| `classic_coordinated_shutdown` | `CoordinatedShutdown` phases, tasks, actor termination tasks | Intermediate |
| `classic_event_bus` | `EventBus` classifiers (`LookupEventBus`, `SubchannelClassification`, `ScanningEventBus`, `ActorEventBus`) | Intermediate |
| `classic_event_stream_dead_letter` | `EventStream`, `DeadLetter` subscription, `DeadLetterSuppression` | Intermediate |
| `classic_timers` | Actor `Timers` (single-shot, key replacement, fixed-delay periodic, cancel) | Intermediate |
| `classic_scheduler` | `ActorSystem::scheduler()` one-off and recurring tasks | Intermediate |
| `classic_fsm_buncher` | Classic `Fsm` with `StateTimeout`, transitions, and termination hooks | Intermediate |
| `classic_router_pool_group` | RoundRobin, Random, Broadcast, ScatterGatherFirstCompleted, SmallestMailbox | Intermediate |
| `classic_consistent_hashing_router` | Cache sharding with `ConsistentHashable` and `ConsistentHashableEnvelope` | Intermediate |
| `classic_worker_pool` | Master with embedded `Router` replacing terminated workers | Intermediate |
| `classic_graceful_stop` | `graceful_stop_with` and custom `Shutdown` draining | Intermediate |
| `classic_backoff_supervisor` | Exponential backoff with `BackoffSupervisor` and `BackoffOpts` | Intermediate |
| `classic_fault_handling_sample` | End-to-end fault-handling sample (`Listener`, `Worker`, `CounterService`, `Counter`, `Storage`) | Practical |
| `classic_mini_rate_limiter` | Rate limiter actor with token replenishment and rejection | Applied |
| `classic_custom_routing_logic` | Custom `RoutingLogic` (`RedundancyRoutingLogic`) | Advanced |
| `classic_dispatcher_selection` | Select a dispatcher with `Props::with_dispatcher` | Applied |
| `classic_mailbox_selection` | Select a mailbox with `Props::with_mailbox` | Applied |
| `classic_logging` | Check log events with `EventFilter` | Applied |
| `classic_aggregator` | Collect hotel quotes until a timeout | Applied |
| `classic_per_session_child` | Create a child for each session | Applied |
| `classic_pipe_to` | Send storage replies with `AskFuture::pipe_to` | Applied |
| `classic_tail_chopping` | Try a backup replica when the primary is slow | Applied |
| `classic_iot_tutorial` | Manage devices in groups | Applied |
| `classic_mini_bank_account` | Keep an account balance in memory | Applied |
| `classic_mini_chatroom` | Handle chat sessions | Applied |

## Stream examples

| Example | Topic | Level |
| :--- | :--- | :--- |
| `stream_quickstart_sample` | `Source`, `Flow`, `Sink`, `RunnableGraph`, demand-driven delivery, `StreamMaterializer::shutdown` | Intro |
| `stream_materializer_attributes_sample` | `StreamMaterializer`, `Attributes`, materialized value composition, fusing and async boundaries | Beginner |
| `stream_custom_graph_stage_sample` | Custom `StageLogic` (`InHandler` and `OutHandler`), `GraphInterpreter`, `DetacherLogic` | Intermediate |

## Remote examples

`remote_testkit_multi_node` and `remote_diagnostics_and_quarantine` run without sockets. The other examples open TCP sockets on `127.0.0.1` with ports chosen by the operating system.

| Example | Topic | Level |
| :--- | :--- | :--- |
| `remote_ping_pong` | Two classic `ActorSystem`s exchanging messages over Artery TCP with `StdRemoteBundle` | Intermediate |
| `remote_actor_selection` | `SelectionEnvelope` over Artery TCP and cross-node `Identify` / `ActorIdentity` | Intermediate |
| `remote_association_lifecycle` | Association setup, `RemoteDeathWatch` heartbeats, quarantine, peer restart, and shutdown | Intermediate |
| `remote_serializer_and_envelope` | Custom `RemoteSerializerPort` implementations and `InboundEnvelope` headers | Intermediate |
| `remote_diagnostics_and_quarantine` | `PhiAccrualFailureDetector`, `QuarantineAssociation`, `RecordingFlightRecorder`, and `RollingEventLog` | Intermediate |
| `remote_testkit_multi_node` | Network partitions and handshake recovery with `FakeClock`, `FakeTimer`, and `FakeTransport` | Intermediate |

## Adaptors and ports

| Example | Topic | Command |
| :--- | :--- | :--- |
| `typed_adaptor_std_hello` | Typed `ActorSystem` on the default `std` runtime sharing `typed_adaptor_greeter` with `AskPattern::ask` and `when_terminated` | `cargo run -p fraktor-examples --example typed_adaptor_std_hello` |
| `typed_adaptor_tokio_hello` | Typed `ActorSystem::create_with_setup` with `TokioRuntimeSetup` running the same `typed_adaptor_greeter` guardian | `cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio` |
| `adaptor_std_hello` | Classic `ActorSystem::create_with_setup` on the default `std` runtime with `tell` and synchronous `ask` | `cargo run -p fraktor-examples --example adaptor_std_hello` |
| `adaptor_tokio_hello` | Classic `ActorSystem::create_with_setup` with `TokioRuntimeSetup` and async `.await` | `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio` |
| `custom_port_minimal` | Custom `fraktor-actor-port` virtual clock and manual drive loop | `cargo run -p fraktor-examples --example custom_port_minimal` |

## Check the `no_std` library

`no_std_minimal` is a library module in `examples/src/no_std_minimal.rs`. Check the library for the embedded target, then run its integration tests on the host.

```sh
cargo check -p fraktor-examples --lib --no-default-features --target thumbv7em-none-eabihf
cargo test -p fraktor-examples --test no_std_minimal_test
```

## Integration test examples (`examples/tests/`)

- `typed_sync_testing`: Synchronous testing with `BehaviorTestKit` and `TestInbox`.
- `typed_async_testing`: Asynchronous testing with `ActorTestKit` and `TestProbe`.
- `classic_testkit_guide`: Classic TestKit (`FraktorSpec`, `TestProbe`, `within`, `TestActorRef`, `TestFsmRef`, `EventFilter`).
- `typed_timer_patterns`, `typed_logging`, `typed_mailbox_selection`, `typed_dispatcher_selection`, `classic_consistent_hashing_router`, `classic_graceful_stop`, `classic_backoff_supervisor`: Executable test suites verifying the corresponding examples end to end.
