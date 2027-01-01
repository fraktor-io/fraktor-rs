# API reference

English | [日本語](api-reference.ja.md)

This page lists the workspace crates, their `no_std` compatibility, and their primary public modules.

## Rustdoc

The [published rustdoc](https://docs.fraktor.io/api/) covers the crates listed on this page, except `fraktor-testkit-pbt`. It is built from `main` once a day.

The API documentation of each released crate is on docs.rs at `https://docs.rs/<crate>/latest/<crate_module>/`, where `<crate_module>` is the crate name with `-` replaced by `_`. For example, [`fraktor-actor-typed`](https://crates.io/crates/fraktor-actor-typed) has its documentation at [docs.rs/fraktor-actor-typed](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/). The `Links` column of the tables under Workspace crate map leads to crates.io and docs.rs for each published crate. The rustdoc above follows `main`, and docs.rs shows the latest release.

To build it yourself, run this command at the repository root. It includes `TokioRuntimeSetup` and `TracingLogger` in `fraktor_actor::adaptor`, both transport bundles in `fraktor_remote`, both bundles in `fraktor_persistence`, and the `client` and `gateway` entry points in `fraktor_edge`.

```sh
cargo doc --workspace --no-deps --features fraktor-actor/tokio,fraktor-actor/tracing,fraktor-remote/tokio,fraktor-persistence/tokio,fraktor-edge/client,fraktor-edge/gateway,fraktor-actor-adaptor-embassy/embassy-time --open
```

## Import conventions

The crates are published on crates.io, except those marked `Not published` in the tables below. Their APIs can still change before 1.0. Import types directly from their defining crate path rather than assuming umbrella re-exports:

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

| Crate | Links | `no_std` | Primary public modules |
| :--- | :--- | :--- | :--- |
| `fraktor-actor-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-typed-kernel) · [docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/) | Yes (`alloc`) | `actor_ref`, `actor_system`, `adapter`, `behavior`, `context`, `delivery`, `eventstream`, `extension`, `logging`, `pattern`, `props`, `pubsub`, `receptionist`, `routing`, `scheduler`, `spawn_protocol`, `stash`, `timer` |
| `fraktor-actor-typed-domain` | [crates.io](https://crates.io/crates/fraktor-actor-typed-domain) · [docs.rs](https://docs.rs/fraktor-actor-typed-domain/latest/fraktor_actor_typed_domain/) | Yes (no Cargo dependencies, uses `alloc`) | Pure decision logic extracted from `fraktor-actor-typed-kernel` for Lean 4 verification |

### Actor core and ports

| Crate | Links | `no_std` | Primary public modules |
| :--- | :--- | :--- | :--- |
| `fraktor-actor-port` | [crates.io](https://crates.io/crates/fraktor-actor-port) · [docs.rs](https://docs.rs/fraktor-actor-port/latest/fraktor_actor_port/) | Yes (`alloc`) | `ExecutionHost`, `Clock`, `Transport`, `TaskSpawner`, `ThreadSpawner`, `ThreadFactory`, `DispatcherExecutor`, `Runnable`, `dns`, `id`, `scheduler`, `supervision`, `sync` |
| `fraktor-actor-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-kernel) · [docs.rs](https://docs.rs/fraktor-actor-kernel/latest/fraktor_actor_kernel/) | Yes (`alloc`) | `kernel` (classic `actor`, `actor::system_driver`, `executor`, `message`, `runtime_setup`, `actor::scheduler`, `sync`, and related modules) |
| `fraktor-actor-domain` | [crates.io](https://crates.io/crates/fraktor-actor-domain) · [docs.rs](https://docs.rs/fraktor-actor-domain/latest/fraktor_actor_domain/) | Yes (no Cargo dependencies, uses `alloc`) | Pure domain models and decision logic extracted from `fraktor-actor-kernel` for Lean 4 verification |

### Actor adaptors and bundle

| Crate | Links | `std` / runtime | Role |
| :--- | :--- | :--- | :--- |
| `fraktor-actor` | [crates.io](https://crates.io/crates/fraktor-actor) · [docs.rs](https://docs.rs/fraktor-actor/latest/fraktor_actor/) | Optional (`std` default, `tokio`, `tracing`, `wasm`, and `embassy` optional) | Bundle crate that exposes `adaptor` (`StdRuntimeSetup`, `ManualRuntimeSetup`, `TokioRuntimeSetup`, `ChannelBoundary`, `TracingLogger`) and links one `ExecutionHost` (`links = "fraktor_actor_execution_host"`) |
| `fraktor-actor-typed` | [crates.io](https://crates.io/crates/fraktor-actor-typed) · [docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/) | Optional (`std` default, `tokio`, `tracing`, `wasm`, and `embassy` optional) | Bundle crate that links `fraktor-actor`; link it with `use fraktor_actor_typed as _;` and start systems with `ActorSystem::create` |
| `fraktor-actor-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-std) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-std/latest/fraktor_actor_adaptor_std/) | `std` | Standard-library port implementations (`StdExecutionHost`, `SystemClock`, `ChannelBoundary`) |
| `fraktor-actor-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-tokio/latest/fraktor_actor_adaptor_tokio/) | Tokio | Tokio runtime integration (`TokioClock`, `TokioSpawner`, `TokioChannel`) |
| `fraktor-actor-adaptor-wasm` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-wasm) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-wasm/latest/fraktor_actor_adaptor_wasm/) | Single-threaded Wasm | Browser and Node event loop integration (`WasmExecutionHost`, `Host`, `WasmRuntimeSetup`, `WasmPump`, `HostWakeSignal`) |
| `fraktor-actor-adaptor-embassy` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-embassy) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-embassy/latest/fraktor_actor_adaptor_embassy/) | `no_std` + `alloc` | Embassy integration for Cortex-M (`EmbassyExecutionHost`, `EmbassyHost`, `EmbassyRuntimeSetup`, `EmbassyPump`, `EmbassyProfile`) |

### Stream layer

| Crate | Links | `no_std` / runtime | Primary public modules / role |
| :--- | :--- | :--- | :--- |
| `fraktor-stream-port` | [crates.io](https://crates.io/crates/fraktor-stream-port) · [docs.rs](https://docs.rs/fraktor-stream-port/latest/fraktor_stream_port/) | Yes (no Cargo dependencies, uses `alloc`) | Port traits connecting `fraktor-stream-kernel` to host IO and codecs |
| `fraktor-stream-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-typed-kernel) · [docs.rs](https://docs.rs/fraktor-stream-typed-kernel/latest/fraktor_stream_typed_kernel/) | Yes (`alloc`) | `actor_flow`, `actor_sink`, `actor_source`, `materializer`, `pub_sub` |
| `fraktor-stream-domain` | [crates.io](https://crates.io/crates/fraktor-stream-domain) · [docs.rs](https://docs.rs/fraktor-stream-domain/latest/fraktor_stream_domain/) | Yes (zero deps) | Pure value objects and decision logic extracted for Lean 4 verification |
| `fraktor-stream-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-kernel) · [docs.rs](https://docs.rs/fraktor-stream-kernel/latest/fraktor_stream_kernel/) | Yes (`alloc`) | `kernel` (`async_map`, `async_time`, `attributes`, `boundary`, `dsl`, `error`, `materializer`) |
| `fraktor-stream-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-std) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-std/latest/fraktor_stream_adaptor_std/) | `std` | Standard-library IO adaptor implementing `fraktor-stream-port` |
| `fraktor-stream-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-tokio/latest/fraktor_stream_adaptor_tokio/) | `std` + Tokio | `tcp` (Tokio TCP stream adaptor implementing `fraktor-stream-port`) |
| `fraktor-stream-adaptor-deflate` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-deflate) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-deflate/latest/fraktor_stream_adaptor_deflate/) | `no_std` + `alloc` | Deflate codec adaptor implementing `fraktor-stream-port` |
| `fraktor-stream-adaptor-zstd` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-zstd) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-zstd/latest/fraktor_stream_adaptor_zstd/) | `std` | Zstd codec adaptor implementing `fraktor-stream-port` |
| `fraktor-stream` | [crates.io](https://crates.io/crates/fraktor-stream) · [docs.rs](https://docs.rs/fraktor-stream/latest/fraktor_stream/) | `std` | Stream bundle exposing `dsl` with standard adaptors wired |
| `fraktor-stream-typed` | [crates.io](https://crates.io/crates/fraktor-stream-typed) · [docs.rs](https://docs.rs/fraktor-stream-typed/latest/fraktor_stream_typed/) | `std` | `StreamTypedBundle` (`system_materializer`, `actor_materializer`; with `config`, also `actor_system_setup`) |

### Remote layer

| Crate | Links | Environment | Public API |
| :--- | :--- | :--- | :--- |
| `fraktor-remote-port` | [crates.io](https://crates.io/crates/fraktor-remote-port) · [docs.rs](https://docs.rs/fraktor-remote-port/latest/fraktor_remote_port/) | `no_std` | Port traits for Artery remote transport |
| `fraktor-remote-domain` | [crates.io](https://crates.io/crates/fraktor-remote-domain) · [docs.rs](https://docs.rs/fraktor-remote-domain/latest/fraktor_remote_domain/) | `no_std` | Pure protocol judgments extracted for Lean 4 verification |
| `fraktor-remote-kernel` | [crates.io](https://crates.io/crates/fraktor-remote-kernel) · [docs.rs](https://docs.rs/fraktor-remote-kernel/latest/fraktor_remote_kernel/) | `no_std` + `alloc` (optional `std`) | `kernel` sans-IO Artery state machines (TCP framing, envelope header, handshake, compression), and the timers (`SchedulerRemoteTimer`) and the `FlushOnShutdown` actor on an actor system |
| `fraktor-remote-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-std) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-std/latest/fraktor_remote_adaptor_std/) | `std` | `StdTcpListener`, `StdTcpConnection`, `StdRemoteClock` |
| `fraktor-remote-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-tokio/latest/fraktor_remote_adaptor_tokio/) | `std` + Tokio | `TokioTcpListener`, `TokioTcpConnection`, `TokioRemoteClock` |
| `fraktor-remote` | [crates.io](https://crates.io/crates/fraktor-remote) · [docs.rs](https://docs.rs/fraktor-remote/latest/fraktor_remote/) | `std` / Tokio | `StdRemoteBundle` by default, `TokioRemoteBundle` with `tokio` |

### Persistence

| Crate | Links | Environment | Public API |
| :--- | :--- | :--- | :--- |
| `fraktor-persistence-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-domain) · [docs.rs](https://docs.rs/fraktor-persistence-domain/latest/fraktor_persistence_domain/) | `no_std` | `at_least_once_delivery`, `effector` (`EventsourcedMode`), `event_sourcing` (`Recovery`, `SequenceNr`, `SnapshotSelectionCriteria`), `journal`, `plugin_drain`, `slice`, `DurableStateRevision`, `QueryCursor`, `TimeUuid` |
| `fraktor-persistence-typed-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-domain) · [docs.rs](https://docs.rs/fraktor-persistence-typed-domain/latest/fraktor_persistence_typed_domain/) | `no_std` | `durable_state`, `effector` (`EffectorLifecycle`, `TypedStashOverflowStrategy`), `event_sourcing` (`RetentionCriteria`), `state_effector` |
| `fraktor-persistence-port` | [crates.io](https://crates.io/crates/fraktor-persistence-port) · [docs.rs](https://docs.rs/fraktor-persistence-port/latest/fraktor_persistence_port/) | `no_std` + `alloc` | `JournalPort`, `SnapshotStorePort`, `DurableStateStorePort`, `ReadJournalPort` |
| `fraktor-persistence-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-kernel/latest/fraktor_persistence_kernel/) | `no_std` + `alloc` | `adapter`, `classic`, `delivery`, `durable_state`, `extension` (`DurableStateStoreRegistry`, `Persistence`, `PersistenceSetup`, `PluginSettings`), `journal`, `lifecycle`, `permitter`, `replay`, `snapshot` |
| `fraktor-persistence-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-typed-kernel/latest/fraktor_persistence_typed_kernel/) | `no_std` + `alloc` | `behavior`, `durable_state`, `signal`, `state`, `EventSourcedEffector`, `EventSourcedEffectorConfig` |
| `fraktor-persistence-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-std) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-std/latest/fraktor_persistence_adaptor_std/) | `std` | `driver` (`BlockingPortFuture`), `storage` (`FileJournal`, `LocalSnapshotStore`, `FileDurableStateStore`) |
| `fraktor-persistence-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-tokio/latest/fraktor_persistence_adaptor_tokio/) | `std` + Tokio | `TokioPluginExecutor`, `TokioJournal`, `TokioSnapshotStore`, `TokioPortFuture` |
| `fraktor-persistence` | [crates.io](https://crates.io/crates/fraktor-persistence) · [docs.rs](https://docs.rs/fraktor-persistence/latest/fraktor_persistence/) | `std` / Tokio | `PersistenceBundle` (`file_persistence_setup`, `file_journal_plugin`, `local_snapshot_store_plugin`; with `tokio`, also `tokio_journal_plugin` and `tokio_snapshot_store_plugin`) |
| `fraktor-persistence-typed` | [crates.io](https://crates.io/crates/fraktor-persistence-typed) · [docs.rs](https://docs.rs/fraktor-persistence-typed/latest/fraktor_persistence_typed/) | Optional `std` | `PersistenceTypedBundle` |
| `fraktor-persistence-query` | [crates.io](https://crates.io/crates/fraktor-persistence-query) · [docs.rs](https://docs.rs/fraktor-persistence-query/latest/fraktor_persistence_query/) | `no_std` + `alloc` | `PersistenceQuery`, `ReadJournal`, `PortReadJournal`, `RegistryReadJournal`, `DurableStateStoreQuery`, `EventEnvelope`, `Offset`, `PersistenceId` |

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

| Crate | Links | Environment | Public API |
| :--- | :--- | :--- | :--- |
| `fraktor-config-port` | [crates.io](https://crates.io/crates/fraktor-config-port) · [docs.rs](https://docs.rs/fraktor-config-port/latest/fraktor_config_port/) | `no_std` + `alloc` | `ConfigSource`, `EnvError`, `EnvProvider`, `IncludeError`, `IncludeKind`, `IncludeOutcome`, `IncludeRequest`, `IncludeResolver`, `SourceSyntax` |
| `fraktor-config-domain` | [crates.io](https://crates.io/crates/fraktor-config-domain) · [docs.rs](https://docs.rs/fraktor-config-domain/latest/fraktor_config_domain/) | `no_std` | `concat`, `env`, `include`, `literal`, `merge`, `resolve`, `text`, `units` |
| `fraktor-config-kernel` | [crates.io](https://crates.io/crates/fraktor-config-kernel) · [docs.rs](https://docs.rs/fraktor-config-kernel/latest/fraktor_config_kernel/) | `no_std` + `alloc` | `Config`, `ConfigError`, `include`, `render`, `resolve`, `value` |

### Coordination and cluster domains

| Crate | Links | Environment | Public API |
| :--- | :--- | :--- | :--- |
| `fraktor-coordination-domain` | [crates.io](https://crates.io/crates/fraktor-coordination-domain) · [docs.rs](https://docs.rs/fraktor-coordination-domain/latest/fraktor_coordination_domain/) | `no_std` | `LeaseHolder`, `can_acquire`, `holds_lease`, `heartbeat_interval` |
| `fraktor-coordination` | [crates.io](https://crates.io/crates/fraktor-coordination) · [docs.rs](https://docs.rs/fraktor-coordination/latest/fraktor_coordination/) | `no_std` + `alloc` | `lease` |
| `fraktor-cluster-domain` | Not published | `no_std` | `app_version`, `member` |
| `fraktor-cluster-sharding-domain` | Not published | `no_std` | `allocation`, `coordinator`, `entity` |
| `fraktor-distributed-data-domain` | Not published | `no_std` | `lww_register`, `pruning_state`, `version_vector`, `majority_size` |

### Edge

| Crate | Links | Environment | Public API |
| :--- | :--- | :--- | :--- |
| `fraktor-edge-port` | [crates.io](https://crates.io/crates/fraktor-edge-port) · [docs.rs](https://docs.rs/fraktor-edge-port/latest/fraktor_edge_port/) | `no_std` + `alloc` | `EdgeLinkPort`, `EdgeCodecPort`, `EdgeClockPort`, `EdgeTimerPort`, `frame` |
| `fraktor-edge-domain` | [crates.io](https://crates.io/crates/fraktor-edge-domain) · [docs.rs](https://docs.rs/fraktor-edge-domain/latest/fraktor_edge_domain/) | `no_std` | `EdgeProfile`, `EdgeCreditBudget`, `EdgeReconnectBackoff`, `offline`, `sequence`, `session`, `wire` |
| `fraktor-edge-kernel` | [crates.io](https://crates.io/crates/fraktor-edge-kernel) · [docs.rs](https://docs.rs/fraktor-edge-kernel/latest/fraktor_edge_kernel/) | `no_std` + `alloc` | `EdgeClientBridge`, `EdgeGatewayProxy`, `message`, `wire` |
| `fraktor-edge-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-edge-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-edge-adaptor-tokio/latest/fraktor_edge_adaptor_tokio/) | `std` + Tokio | `hub`, `TokioEdgeGateway` |
| `fraktor-edge` | [crates.io](https://crates.io/crates/fraktor-edge) · [docs.rs](https://docs.rs/fraktor-edge/latest/fraktor_edge/) | `no_std` | `EdgeConfig` (with the `client` and `gateway` features) |

### Testkits

| Crate | Links | `std` | Primary public modules |
| :--- | :--- | :--- | :--- |
| `fraktor-testkit-typed` | [crates.io](https://crates.io/crates/fraktor-testkit-typed) · [docs.rs](https://docs.rs/fraktor-testkit-typed/latest/fraktor_testkit_typed/) | `std` | `actor_test_kit`, `behavior_test_kit`, `logging_test_kit`, `test_probe`, `TestKitSettings` |
| `fraktor-testkit` | [crates.io](https://crates.io/crates/fraktor-testkit) · [docs.rs](https://docs.rs/fraktor-testkit/latest/fraktor_testkit/) | `std` | `fraktorspec`, `test_kit`, `test_actor_ref`, `test_fsm_ref`, `event_filter`, `manual_scheduler`, `DefaultTimeout`, `ImplicitSender` |
| `fraktor-stream-testkit` | [crates.io](https://crates.io/crates/fraktor-stream-testkit) · [docs.rs](https://docs.rs/fraktor-stream-testkit/latest/fraktor_stream_testkit/) | `std` | `testkit` (`TestSubscriber`, `TestPublisher`, `TestSink`, `GraphSourceProbe`) |
| `fraktor-remote-testkit` | [crates.io](https://crates.io/crates/fraktor-remote-testkit) · [docs.rs](https://docs.rs/fraktor-remote-testkit/latest/fraktor_remote_testkit/) | `std` | `FakeClock`, `FakeTimer`, and `FakeTransport` |
| `fraktor-persistence-testkit` | [crates.io](https://crates.io/crates/fraktor-persistence-testkit) · [docs.rs](https://docs.rs/fraktor-persistence-testkit/latest/fraktor_persistence_testkit/) | `std` | `memory`, `fault` |
| `fraktor-persistence-tck` | [crates.io](https://crates.io/crates/fraktor-persistence-tck) · [docs.rs](https://docs.rs/fraktor-persistence-tck/latest/fraktor_persistence_tck/) | `std` | `JournalTck`, `SnapshotStoreTck`, `DurableStateStoreTck`, `TckMode`, `drive_port_future`, `file_dispatcher` |
| `fraktor-testkit-itf` (in `tools/`) | Not published | `std` | `cache`, `replay` |
| `fraktor-testkit-pbt` (in `tools/`) | Not published | `std` | `boundary`, `corpus`, `rng`, `runner`, `shrink` |

## Related pages

- [Getting started](getting-started.md)
- [Concepts](concepts.md)
- [Guides](guides.md)
- [Examples](examples.md)
