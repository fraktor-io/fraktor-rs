# Visibility of the Kernel Modules (#1203)

English | [日本語](issue-1203-kernel-module-visibility.ja.md)

[#1203](https://github.com/fraktor-io/fraktor-rs/issues/1203) lists 29 `pub` kernel modules that no production source of another crate named at that time, and asks for one decision for each. This page records the decisions. The users were counted again at `c38fcf2ff4`, because several modules have gained users since the issue was written. The users of `collections` were counted once more at `0bd764f5e8`.

A module is public when one of these holds. Otherwise it is internal.

- Another crate uses it in production, or an example, the fuzz workspace, or the CodSpeed workspace does.
- A public signature of another module names one of its types.
- It corresponds to a public API of Apache Pekko v2.0.0. Making such a type internal is a difference in the public API and needs the approval of the owner.

## Decisions

| Module | Decision | Reason |
| --- | --- | --- |
| `fraktor_actor_kernel::kernel::collections` | public | `fraktor-remote-kernel` uses `frequency_sketch` and `wildcard_index` in production. The submodules are decided below. |
| `fraktor_actor_kernel::kernel::io` | public | DNS record and settings types that an async DNS extension exchanges with its users (`DnsProtocol.scala:39`, a public object). |
| `fraktor_actor_kernel::kernel::execution_context` | public | `fraktor-persistence-adaptor-std` serializes file work with it. |
| `fraktor_stream_kernel::kernel::flow_control` | public | Kill switches and the other operators that control a running stream. The remote kernel uses them. |
| `fraktor_stream_kernel::kernel::substream` | public | `SubSink` is in the public alias `FlattenSubSource`, and `SubSource` belongs to the public `SubSourceOutlet`. |
| `fraktor_stream_kernel::kernel::stream_ref` | internal | Stage state and protocol of stream references. No public signature or other crate names it, and Pekko marks these types `@InternalApi` (`SourceRefImpl.scala:31-47`, `StreamRefsProtocol.scala:21-46`). |
| `fraktor_stream_kernel::kernel::hub` | public | `BroadcastHub`, `MergeHub`, and `PartitionHub` operators. The remote kernel uses them. |
| `fraktor_stream_kernel::kernel::buffer` | internal | Ring buffers that operators use inside. No public signature names them, and Pekko marks them `@InternalApi` (`Buffers.scala:23-25,54-56,153-155`). |
| `fraktor_stream_kernel::kernel::stage_actor` | public | The stage actor that a user's own stage obtains. `fraktor-stream-typed-kernel` and two examples use the module. |
| `fraktor_stream_kernel::kernel::fusing` | public | Two user examples build a custom stage and an island from it. |
| `fraktor_stream_kernel::kernel::supervision` | public | The supervision decider that a user passes to a stream. |
| `fraktor_remote_kernel::kernel::quarantine` | public | Two examples show quarantine handling with it. |
| `fraktor_remote_kernel::kernel::handshake` | public | `HandshakeSettings` is an input of the remote bundle. Five examples use the module. |
| `fraktor_remote_kernel::kernel::reliable_delivery` | not applicable | The module no longer exists (removed in `92269ae30e`). |
| `fraktor_remote_kernel::kernel::system_message` | public | Its types are in public signatures of `ControlConnection`, `InboundMessage`, and `RemoteAssociation`. |
| `fraktor_remote_kernel::kernel::association` | public | The remote bundle builds and returns `AssociationRegistry`. |
| `fraktor_remote_kernel::kernel::envelope` | public | The fuzz and CodSpeed workspaces and five examples use it. Its contracts stay `interface`. |
| `fraktor_remote_kernel::kernel::failure_detector` | public | Users choose and configure a failure detector. Two examples do so. |
| `fraktor_remote_kernel::kernel::compression` | public | `InboundSampling` is an input of a hand-wired connection in five examples. |
| `fraktor_remote_kernel::kernel::connection` | public | The connection that a user wires to a transport without a bundle. Five examples do so. |
| `fraktor_remote_kernel::kernel::control` | public | `UniqueAddress` and the control codec. The bundle, the fuzz workspace, and five examples use it. Its contracts stay `interface`. |
| `fraktor_remote_kernel::kernel::framing` | public | The bundle and the fuzz and CodSpeed workspaces use the frame decoder. Its contracts stay `interface`. |
| `fraktor_remote_kernel::kernel::compress` | internal, narrowed | The count-min sketch and the heavy hitters behind `compression`. No public signature names them, and Pekko documents them as internal (`TopHeavyHitters.scala:22`, `CountMinSketch.java:21`). |
| `fraktor_remote_kernel::kernel::control_junction` | public | `RemoteAssociation` returns its types from public methods. |
| `fraktor_remote_kernel::kernel::shutdown` | public | An example shuts a transport down with `ArteryTransportShutdown`. |
| `fraktor_remote_kernel::kernel::flush` | public | `FlushedAssociation` is a supertrait of the public trait `TransportAssociation`. |
| `fraktor_remote_kernel::kernel::large_message` | public | `RemoteAssociation::set_router` takes `LargeMessageRouter`, and `send_routed` returns `LargeMessageError`. |
| `fraktor_remote_kernel::kernel::queue_distribution` | public | An example routes an actor selection with it. |
| `fraktor_remote_kernel::kernel::event_log` | public | The diagnostics example reads `RollingEventLog`. |

## Submodules of `collections`

The paths of the Pekko files are under `actor/src/main/scala/org/apache/pekko/util/`.

| Submodule | Decision | Reason |
| --- | --- | --- |
| `frequency_sketch` | public | `fraktor-remote-kernel` uses it (`compress/hit_counter.rs:22`). |
| `wildcard_index` | public | `fraktor-remote-kernel` uses it (`large_message/large_message_router.rs:29`), and `WildcardIndexError` is in `DeployError::Index` and `LargeMessageError::InvalidDestination`. |
| `double_linked_list` | internal, narrowed | `@InternalApi private[pekko]` (`DoubleLinkedList.scala:22-27`). |
| `immutable_int_map` | internal, narrowed | `@InternalApi private[pekko]` (`ImmutableIntMap.scala:24-36`). |
| `recency_list` | internal, narrowed | `@InternalApi private[pekko]` (`RecencyList.scala:25-26,46-47`). |
| `frequency_list` | internal, narrowed | `@InternalApi private[pekko]` (`FrequencyList.scala:25-26,63-64`). |
| `segmented_recency_list` | internal, narrowed | `@InternalApi private[pekko]` (`SegmentedRecencyList.scala:25-26,50-51`). |
| `index` | public | A public class in Pekko (`Index.scala:27,205`). |
| `message_buffer` | public | Public classes in Pekko (`MessageBuffer.scala:24,184`). |
| `bounded_blocking_queue` | public | A public class in Pekko (`BoundedBlockingQueue.scala:27`). |

### Callers outside the actor kernel

The production callers of `collections` in other crates are these three files of `fraktor-remote-kernel`. The examples, the fuzz workspace, and the CodSpeed workspace do not name `collections`.

| Caller | Items |
| --- | --- |
| `crates/remote/kernel/src/kernel/compress/hit_counter.rs:22` | `frequency_sketch::{FastFrequencySketch, FastFrequencySketchSettings}` |
| `crates/remote/kernel/src/kernel/large_message/large_message_router.rs:29` | `wildcard_index::WildcardIndex` |
| `crates/remote/kernel/src/kernel/large_message/large_message_error.rs:21` | `wildcard_index::WildcardIndexError` |

Because of them `collections`, `frequency_sketch`, and `wildcard_index` stay `pub`, and only the submodules without such a caller are narrowed. `fraktor-remote-kernel` needs no change.

### Items of `frequency_sketch`

`FastFrequencySketch` and `FastFrequencySketchSettings` are public, and so are `StringHashCode`, `FrequencySketchHasher`, and `FrequencySketchError`, which their public signatures name. `FrequencySketch`, `FrequencySketchSettings`, and `StringHasher` are internal: only tests use them, and Pekko marks the sketch `@InternalApi private[pekko]` (`FrequencySketch.scala:44-45,129-130`). They are `pub(crate)` (#3488), and their tests run inside the crate. One of these tests measures the real allocator. The unit tests of the kernel already have one global allocator, which counts the requests of the measuring thread only, so the test uses it and needs no binary of its own.

### Contracts of the narrowed modules

The specs of `recency_list`, `frequency_list`, and `segmented_recency_list` are `boundary` specs in the `0.2.x` form. Their replays run inside the crate through `quint-connect`, and the negative controls are runs of the specs.

The narrowed modules have no production caller in the kernel. They stay as ports of Pekko utilities, with `#[expect(dead_code, unused_imports, reason = "...")]`, which fails the build as soon as it is no longer needed.
