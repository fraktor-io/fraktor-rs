# API reference

English | [日本語](api-reference.ja.md)

This page lists the workspace crates, their `no_std` compatibility, and their primary public modules.

## Rustdoc

The [published rustdoc](https://docs.fraktor.io/api/) covers the crates listed on this page, except `fraktor-testkit-pbt`. It is built from `main` once a day.

To build it yourself, run this command at the repository root. It includes `TokioRuntimeSetup` and `TracingLogger` in `fraktor_actor::adaptor`, both transport bundles in `fraktor_remote`, both bundles in `fraktor_persistence`, and the `client` and `gateway` entry points in `fraktor_edge`.

```sh
cargo doc --workspace --no-deps --features fraktor-actor/tokio,fraktor-actor/tracing,fraktor-remote/tokio,fraktor-persistence/tokio,fraktor-edge/client,fraktor-edge/gateway,fraktor-actor-adaptor-embassy/embassy-time --open
```

## Import conventions

All workspace crates currently set `publish = false` while pre-release APIs stabilize. Import types directly from their defining crate path rather than assuming umbrella re-exports:

- Typed actors: `fraktor_actor_typed_kernel::{actor_ref, actor_system, behavior, context, stash, timer, ...}`
- Classic actors: `fraktor_actor_kernel::kernel::actor::...`
- Standard-library and Tokio adaptors: `fraktor_actor::adaptor::...`, `fraktor_actor_adaptor_std::...`, `fraktor_actor_adaptor_tokio::...`
- Streams: `fraktor_stream_kernel::kernel::{attributes, boundary, dsl, error, materializer}` and `fraktor_stream::dsl`
- Typed streams: `fraktor_stream_typed_kernel::{actor_flow, actor_sink, actor_source, materializer, pub_sub}`

## ActorSystem startup, runtimes, and drivers

### Unified constructors

Both typed and classic `ActorSystem` types share the same fallible startup entry points. `ActorSystemSetup` implements `From<S>` for every `Setup`, so you can pass a single runtime setup directly or combine setups with `.and(...)` / `.with_setup(...)`. Adding a second runtime setup replaces the earlier one.

| API | Type path | Constructors | Error type |
| :--- | :--- | :--- | :--- |
| Typed | `fraktor_actor_typed_kernel::actor_system::ActorSystem<T>` | `create(guardian, name)`, `create_with_setup(guardian, name, setup)`, `create_with_setup_and_props(guardian, name, setup, props)`, `try_create_with_setup(guardian, name, setup)` | `ExtensionError` |
| Classic | `fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem` | `create(name)`, `create_with_setup(name, setup)`, `try_create_with_setup(name, setup)` | `ConfigurationError` |

Explicit-boundary constructors (`new`, `with_setup`, `try_with_setup`, plus typed `with_props` / `with_setup_and_props` and classic `try_new`) remain available for direct `ShardBoundary` wiring and return a configuration error if `setup` also selects a runtime.

### Runtime setups

| Setup | Defining path | Feature / environment | Constructors |
| :--- | :--- | :--- | :--- |
| `StdRuntimeSetup` | `fraktor_actor::adaptor::StdRuntimeSetup` | `std` (default; registered in `DEFAULT_RUNTIMES`) | Unit struct (`StdRuntimeSetup`) |
| `ManualRuntimeSetup` | `fraktor_actor::adaptor::ManualRuntimeSetup` | `std` | `new()`, `with_clock(Arc<dyn Clock>)` |
| `TokioRuntimeSetup` | `fraktor_actor::adaptor::TokioRuntimeSetup` | `tokio` | `current()`, `try_current()`, `new(Handle)` |
| `EmbassyRuntimeSetup` | `fraktor_actor_adaptor_embassy::EmbassyRuntimeSetup` | `no_std` + `alloc` (`embassy`) | `new(Arc<dyn EmbassyHost>)`, `with_profile(EmbassyProfile)`, `with_boundary_capacity(usize)` |
| `WasmRuntimeSetup` | `fraktor_actor_adaptor_wasm::WasmRuntimeSetup` | Single-threaded Wasm (`wasm`) | `new(Arc<dyn Host>)` |
| `BoundaryRuntimeSetup` | `fraktor_actor_kernel::kernel::runtime_setup::BoundaryRuntimeSetup` | `no_std` + `alloc` | `new(Arc<dyn ShardBoundary>)` (single-use per system) |

### Drivers, pumps, and runtime extension points

Single-threaded hosts without background threads drive an `ActorSystem` cooperatively through a weak-reference driver while the application keeps ownership of the system.

| Type / symbol | Defining path | Role |
| :--- | :--- | :--- |
| `SystemDriver`, `DriveStep`, `DriveEnd`, `DriverAttachError` | `fraktor_actor_kernel::kernel::actor::system_driver` | Weak-reference cooperative driver (`attach`, `step`, `poll_end`, `when_terminated`) |
| `EmbassyPump` | `fraktor_actor_adaptor_embassy::EmbassyPump` | Embassy host pump wrapping `SystemDriver` (`attach`, `pump`, `on_timer`, `wake_signal`) |
| `WasmPump` | `fraktor_actor_adaptor_wasm::WasmPump` | Single-threaded Wasm host pump wrapping `SystemDriver` (`attach`, `pump`, `on_timer`, `wake_signal`) |
| `RuntimeSource`, `PreparedBoundary`, `DEFAULT_RUNTIMES`, `ManualRuntimeRequired` | `fraktor_actor_kernel::kernel::runtime_setup` | Kernel traits and link-time default runtime slice backing `Setup::runtime_source` |

## Workspace crate map

### Typed actor layer

| Crate | `no_std` | Primary public modules |
| :--- | :--- | :--- |
| `fraktor-actor-typed-kernel` | Yes (`alloc`) | `actor_ref`, `actor_system`, `adapter`, `behavior`, `context`, `delivery`, `eventstream`, `extension`, `logging`, `pattern`, `props`, `pubsub`, `receptionist`, `routing`, `scheduler`, `spawn_protocol`, `stash`, `timer` |
| `fraktor-actor-typed-domain` | Yes (no Cargo dependencies, uses `alloc`) | Pure decision logic extracted from `fraktor-actor-typed-kernel` for Lean 4 verification |

### Actor core and ports

| Crate | `no_std` | Primary public modules |
| :--- | :--- | :--- |
| `fraktor-actor-port` | Yes (`alloc`) | `ExecutionHost`, `Clock`, `Transport`, `TaskSpawner`, `ThreadSpawner`, `ThreadFactory`, `DispatcherExecutor`, `Runnable`, `dns`, `id`, `scheduler`, `supervision`, `sync` |
| `fraktor-actor-kernel` | Yes (`alloc`) | `kernel` (classic `actor`, `actor::system_driver`, `executor`, `message`, `runtime_setup`, `actor::scheduler`, `sync`, and related modules) |
| `fraktor-actor-domain` | Yes (no Cargo dependencies, uses `alloc`) | Pure domain models and decision logic extracted from `fraktor-actor-kernel` for Lean 4 verification |

### Actor adaptors and bundle

| Crate | `std` / runtime | Role |
| :--- | :--- | :--- |
| `fraktor-actor` | Optional (`std` default, `tokio`, `tracing`, `wasm`, and `embassy` optional) | Bundle crate that exposes `adaptor` (`StdRuntimeSetup`, `ManualRuntimeSetup`, `TokioRuntimeSetup`, `ChannelBoundary`, `TracingLogger`) and links one `ExecutionHost` (`links = "fraktor_actor_execution_host"`) |
| `fraktor-actor-typed` | Optional (`std` default, `tokio`, `tracing`, `wasm`, and `embassy` optional) | Bundle crate that links `fraktor-actor`; link it with `use fraktor_actor_typed as _;` and start systems with `ActorSystem::create` |
| `fraktor-actor-adaptor-std` | `std` | Standard-library port implementations (`StdExecutionHost`, `SystemClock`, `ChannelBoundary`) |
| `fraktor-actor-adaptor-tokio` | Tokio | Tokio runtime integration (`TokioClock`, `TokioSpawner`, `TokioChannel`) |
| `fraktor-actor-adaptor-wasm` | Single-threaded Wasm | Browser and Node event loop integration (`WasmExecutionHost`, `Host`, `WasmRuntimeSetup`, `WasmPump`, `HostWakeSignal`) |
| `fraktor-actor-adaptor-embassy` | `no_std` + `alloc` | Embassy integration for Cortex-M (`EmbassyExecutionHost`, `EmbassyHost`, `EmbassyRuntimeSetup`, `EmbassyPump`, `EmbassyProfile`) |

### Stream layer

| Crate | `no_std` / runtime | Primary public modules / role |
| :--- | :--- | :--- |
| `fraktor-stream-port` | Yes (no Cargo dependencies, uses `alloc`) | Port traits connecting `fraktor-stream-kernel` to host IO and codecs |
| `fraktor-stream-typed-kernel` | Yes (`alloc`) | `actor_flow`, `actor_sink`, `actor_source`, `materializer`, `pub_sub` |
| `fraktor-stream-domain` | Yes (zero deps) | Pure value objects and decision logic extracted for Lean 4 verification |
| `fraktor-stream-kernel` | Yes (`alloc`) | `kernel` (`async_map`, `async_time`, `attributes`, `boundary`, `dsl`, `error`, `materializer`) |
| `fraktor-stream-adaptor-std` | `std` | Standard-library IO adaptor implementing `fraktor-stream-port` |
| `fraktor-stream-adaptor-tokio` | `std` + Tokio | `tcp` (Tokio TCP stream adaptor implementing `fraktor-stream-port`) |
| `fraktor-stream-adaptor-deflate` | `no_std` + `alloc` | Deflate codec adaptor implementing `fraktor-stream-port` |
| `fraktor-stream-adaptor-zstd` | `std` | Zstd codec adaptor implementing `fraktor-stream-port` |
| `fraktor-stream` | `std` | Stream bundle exposing `dsl` with standard adaptors wired |
| `fraktor-stream-typed` | `std` | `StreamTypedBundle` (`system_materializer`, `actor_materializer`; with `config`, also `actor_system_setup`) |

### Remote layer

| Crate | Environment | Public API |
| :--- | :--- | :--- |
| `fraktor-remote-port` | `no_std` | Port traits for Artery remote transport |
| `fraktor-remote-domain` | `no_std` | Pure protocol judgments extracted for Lean 4 verification |
| `fraktor-remote-kernel` | `no_std` + `alloc` (optional `std`) | `kernel` sans-IO Artery state machines (TCP framing, envelope header, handshake, compression), and the timers (`SchedulerRemoteTimer`) and the `FlushOnShutdown` actor on an actor system |
| `fraktor-remote-adaptor-std` | `std` | `StdTcpListener`, `StdTcpConnection`, `StdRemoteClock` |
| `fraktor-remote-adaptor-tokio` | `std` + Tokio | `TokioTcpListener`, `TokioTcpConnection`, `TokioRemoteClock` |
| `fraktor-remote` | `std` / Tokio | `StdRemoteBundle` by default, `TokioRemoteBundle` with `tokio` |

### Persistence

| Crate | Environment | Public API |
| :--- | :--- | :--- |
| `fraktor-persistence-domain` | `no_std` | `at_least_once_delivery`, `effector` (`EventsourcedMode`), `event_sourcing` (`Recovery`, `SequenceNr`, `SnapshotSelectionCriteria`), `journal`, `plugin_drain`, `slice`, `DurableStateRevision`, `QueryCursor`, `TimeUuid` |
| `fraktor-persistence-typed-domain` | `no_std` | `durable_state`, `effector` (`EffectorLifecycle`, `TypedStashOverflowStrategy`), `event_sourcing` (`RetentionCriteria`), `journal_failure`, `state_effector` |
| `fraktor-persistence-port` | `no_std` + `alloc` | `JournalPort`, `SnapshotStorePort`, `DurableStateStorePort`, `ReadJournalPort` |
| `fraktor-persistence-kernel` | `no_std` + `alloc` | `adapter`, `classic`, `delivery`, `durable_state`, `extension` (`DurableStateStoreRegistry`, `Persistence`, `PersistenceSetup`, `PluginSettings`), `journal`, `lifecycle`, `permitter`, `replay`, `snapshot` |
| `fraktor-persistence-typed-kernel` | `no_std` + `alloc` | `behavior`, `durable_state`, `signal`, `state`, `EventSourcedEffector`, `EventSourcedEffectorConfig`, `PersistenceConfig` |
| `fraktor-persistence-adaptor-std` | `std` | `driver` (`BlockingPortFuture`), `storage` (`FileJournal`, `LocalSnapshotStore`, `FileDurableStateStore`) |
| `fraktor-persistence-adaptor-tokio` | `std` + Tokio | `TokioPluginExecutor`, `TokioJournal`, `TokioSnapshotStore`, `TokioPortFuture` |
| `fraktor-persistence` | `std` / Tokio | `PersistenceBundle` (`file_persistence_setup`, `file_journal_plugin`, `local_snapshot_store_plugin`; with `tokio`, also `tokio_journal_plugin` and `tokio_snapshot_store_plugin`) |
| `fraktor-persistence-typed` | Optional `std` | `PersistenceTypedBundle` |
| `fraktor-persistence-query` | `no_std` + `alloc` | `PersistenceQuery`, `ReadJournal`, `PortReadJournal`, `RegistryReadJournal`, `DurableStateStoreQuery`, `EventEnvelope`, `Offset`, `PersistenceId` |

#### Tokio persistence plugins

Create a `TokioPluginExecutor` with a nonzero worker count. Pass a reference to
`TokioJournal::owned_plugin_settings` and `TokioSnapshotStore::owned_plugin_settings`.
Keep the executor alive while the actors accept work. The plugin factory enters its
Tokio context. Inside a call, `tokio::spawn`, `tokio::task::spawn_blocking` and
`Handle::current()` use the runtime that fraktor owns. Open connections there.
A connection tied to the application runtime can fail when the application stops it.

Dropping the owner rejects new calls and lets accepted calls finish in the background.
For a synchronous shutdown, drive or drop outstanding port futures and call
`shutdown_and_wait()` from an independent thread. A call that never finishes can
keep shutdown waiting. The `new` and `plugin_settings` constructors that take a
`Handle` leave shutdown to the application. Keep that runtime alive through the last call.

### Configuration

The `fraktor-config-*` crates are developed in [config-rs](https://github.com/fraktor-io/config-rs) and come from crates.io.

| Crate | Environment | Public API |
| :--- | :--- | :--- |
| `fraktor-config-port` | `no_std` + `alloc` | `ConfigSource`, `EnvError`, `EnvProvider`, `IncludeError`, `IncludeKind`, `IncludeOutcome`, `IncludeRequest`, `IncludeResolver`, `SourceSyntax` |
| `fraktor-config-domain` | `no_std` | `concat`, `env`, `include`, `literal`, `merge`, `resolve`, `text`, `units` |
| `fraktor-config-kernel` | `no_std` + `alloc` | `Config`, `ConfigError`, `include`, `render`, `resolve`, `value` |

### Coordination and cluster domains

| Crate | Environment | Public API |
| :--- | :--- | :--- |
| `fraktor-coordination-domain` | `no_std` | `LeaseHolder`, `can_acquire`, `holds_lease`, `heartbeat_interval` |
| `fraktor-coordination` | `no_std` + `alloc` | `lease` |
| `fraktor-cluster-domain` | `no_std` | `app_version`, `member` |
| `fraktor-cluster-sharding-domain` | `no_std` | `allocation`, `coordinator`, `entity` |
| `fraktor-distributed-data-domain` | `no_std` | `lww_register`, `pruning_state`, `version_vector`, `majority_size` |

### Edge

| Crate | Environment | Public API |
| :--- | :--- | :--- |
| `fraktor-edge-port` | `no_std` + `alloc` | `EdgeLinkPort`, `EdgeCodecPort`, `EdgeClockPort`, `EdgeTimerPort`, `frame` |
| `fraktor-edge-domain` | `no_std` | `EdgeProfile`, `EdgeCreditBudget`, `EdgeReconnectBackoff`, `offline`, `sequence`, `session`, `wire` |
| `fraktor-edge-kernel` | `no_std` + `alloc` | `EdgeClientBridge`, `EdgeGatewayProxy`, `message`, `wire` |
| `fraktor-edge-adaptor-tokio` | `std` + Tokio | `hub`, `TokioEdgeGateway` |
| `fraktor-edge` | `no_std` | `EdgeConfig` (with the `client` and `gateway` features) |

### Testkits

| Crate | `std` | Primary public modules |
| :--- | :--- | :--- |
| `fraktor-testkit-typed` | `std` | `actor_test_kit`, `behavior_test_kit`, `logging_test_kit`, `test_probe`, `TestKitSettings` |
| `fraktor-testkit` | `std` | `fraktorspec`, `test_kit`, `test_actor_ref`, `test_fsm_ref`, `event_filter`, `manual_scheduler`, `DefaultTimeout`, `ImplicitSender` |
| `fraktor-stream-testkit` | `std` | `testkit` (`TestSubscriber`, `TestPublisher`, `TestSink`, `GraphSourceProbe`) |
| `fraktor-remote-testkit` | `std` | `FakeClock`, `FakeTimer`, and `FakeTransport` |
| `fraktor-persistence-testkit` | `std` | `memory`, `fault` |
| `fraktor-persistence-tck` | `std` | `JournalTck`, `SnapshotStoreTck`, `DurableStateStoreTck`, `TckMode`, `drive_port_future`, `file_dispatcher` |
| `fraktor-testkit-itf` (in `tools/`) | `std` | `cache`, `replay` |
| `fraktor-testkit-pbt` (in `tools/`) | `std` | `boundary`, `corpus`, `rng`, `runner`, `shrink` |

## Related pages

- [Getting started](getting-started.md)
- [Concepts](concepts.md)
- [Guides](guides.md)
- [Examples](examples.md)
