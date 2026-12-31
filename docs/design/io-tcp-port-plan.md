# Shared IO Infrastructure and TCP Porting Design

English | [日本語](./io-tcp-port-plan.ja.md)

TCP state and public messages live on the `no_std` actor side, while socket operations and readiness waits are delegated to the host through Port traits. `TcpConnection` attempts non-blocking reads and writes inside an actor receive turn. Connection, accept, readiness notification, and deregistration are delivered by the adaptor. Embedded targets and tests use the same commands and inject a host-appropriate `TcpTransport`. [Issue #1756][issue]

Start timing and phase ordering follow the design decision (owner-approved, 2026-12-11). Classic `IO(Tcp)` remains a non-deprecated official API in Pekko v2.0.0, so it is not marked `do_not_port`. It stays `unported` in the ledger and is scheduled **after `stream`, `remote`, and `Serialization` (#1759)**. Once started, the implementation order is **W1 shared infrastructure -> W2 connections and push data transfer -> W3 Pull Mode and half-close -> W4 std and W5 Tokio -> W6 file transfer**. W4 and W5 can branch independently from W3. The shared part of W6 depends on W3, while end-to-end verification on real sockets requires W4 and W5. Scope and exit criteria for each wave are listed in [Phased implementation](#phased-implementation). UDP is tracked in #1757, DNS in #1758, and Serialization in #1759. TLS is owned by Stream and Remote.

## Upstream reference and current code

The upstream reference is Apache Pekko v2.0.0 commit `9fbd2283b1cf701c90a1223bf621942c191db61f`. All Scala and Java line numbers below point to this commit. Line numbers in this repository point to design baseline `874f3feeb86abe2018b7cbdc5f8c6e0c6d666086`.

| Design basis | Pekko v2.0.0 | Integration point in fraktor |
| --- | --- | --- |
| Extension lookup and `/system/IO-TCP` | [`IO.scala:24-36`][io], [`Tcp.scala:608-668`][tcp-settings] | Type-unique extension registration [`actor_system_extensions.rs:66-115`](../../crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs#L66) and [`system_actor_of`][system-actor] |
| Socket registration, readiness notification, capacity | [`SelectionHandler.scala:59-81,161-197,255-279,367-384`][selection] | Port `core::net` usage example [`nameserver_address_parser.rs:66`](../../crates/actor/port/src/dns/nameserver_address_parser.rs#L66). Kernel already has [`io.rs:1-3`](../../crates/actor/kernel/src/kernel/io.rs#L1) |
| Local child actors, sender, DeathWatch, timers | [`TcpManager.scala:57-69`][tcp-manager], [`TcpIncomingConnection.scala:30-45`][tcp-incoming], [`TcpOutgoingConnection.scala:52-62,108-152`][tcp-outgoing] | [`ActorContext::watch`][watch], [`Scheduler::schedule_once_message`][scheduler], [`ActorRef::tell`][tell] |
| Read/write bytes and messages | [`TcpConnection.scala:263-306,439-504`][connection] | [`ByteString::from_array`][bytes], [`ByteString::copy_to_buffer_from`][bytes-copy], [`Message::new`][message], and [`Message::is_same_instance`][message-identity] |
| Host implementation boundary | [`SelectionHandler.scala:151-163`][selection] | std [`ChannelBoundary::post`][std-boundary], Tokio [`TokioChannel::post`][tokio-boundary], and [`TokioTaskSpawner`][tokio-spawner]. Each implements Port contracts |

## Crate layout and API

Keep dependency directions `fraktor-actor-kernel -> fraktor-actor-port <- fraktor-actor-adaptor-{std,tokio}` and `fraktor-actor-kernel -> fraktor-actor-domain`. `fraktor-actor` or the host application wires concrete adaptors. `kernel`, `kernel-domain`, and `port` are `no_std`. `port` may use `alloc`; `kernel-domain` has no standard library, heap, or external crate dependencies. See the manifests for [kernel][kernel-manifest], [kernel-domain][domain-manifest], [std][std-manifest], and [Tokio][tokio-manifest].

The table below lists the proposed API names and paths. Every public type lives in its own file and is imported from its defining module path. `io.rs` and `tcp.rs` declare child modules only, with zero added re-exports. For example, import `fraktor_actor_port::io::tcp_transport::TcpTransport` from its defining path. Actor and state-transition wiring stays internal to the kernel; external callers use commands, events, extensions, settings, and Port traits where needed.

| Crate and new paths | Primary types and functions | Responsibility |
| --- | --- | --- |
| port `src/io/{tcp_transport,io_selector,io_event_sink,io_event}.rs` | `TcpTransport`, `IoSelector`, `IoEventSink`, `IoEvent` | Registration with channel generation and operation IDs, readiness and completion notifications |
| port `src/io/{tcp_listener_channel,tcp_stream_channel,accepted_tcp_stream,io_error}.rs` | `TcpListenerChannel`, `TcpStreamChannel`, `AcceptedTcpStream`, `IoError` | Accept requests and non-blocking operations, exclusive ownership of transferred sockets, phase-tagged errors |
| port `src/io/{inet_socket_option,tcp_socket_option,socket_option,file_transfer_channel}.rs` | `InetSocketOption`, `TcpSocketOption`, `SocketOption`, `FileTransferChannel` | Cross-host socket option values and optional file range reads |
| kernel-domain `src/io/` | `selector_capacity.rs`, `buffer_pool_state.rs`, `accept_credit.rs`, `read_state.rs`, `write_state.rs`, `connection_phase.rs`, `half_close.rs` | Typed state, transition preconditions, and next-action decisions. Host-facing APIs are defined in kernel |
| kernel `src/kernel/io/` | `io_extension.rs`, `selection_handler.rs`, `buffer_pool.rs`, `buffer_lease.rs` | Extension lookup, capacity reservation and actor notification, buffer ownership |
| kernel `src/kernel/io/tcp/` | `tcp_extension_id.rs`, `tcp_ext.rs`, `tcp_settings.rs`, `tcp_command.rs`, `tcp_event.rs`, `write_command.rs`, `write_ack.rs`, `connection_closed.rs` | Public protocol and configuration |
| kernel (same) | `tcp_manager.rs`, `tcp_listener.rs`, `tcp_incoming_connection.rs`, `tcp_outgoing_connection.rs`, `tcp_connection.rs` | Message handling, child spawning and watching, Port calls, replies. Incoming and outgoing connections share `TcpConnection` once established |
| adaptor-std `src/io/` | `std_tcp_transport.rs`, `std_io_selector.rs`, `std_tcp_listener_channel.rs`, `std_tcp_stream_channel.rs`, `std_file_transfer_channel.rs` | `StdTcpTransport::new() -> Self`. Non-blocking sockets, OS readiness polling, file range reads |
| adaptor-tokio `src/io/` | `tokio_tcp_transport.rs`, `tokio_io_selector.rs`, `tokio_tcp_listener_channel.rs`, `tokio_tcp_stream_channel.rs`, `tokio_file_transfer_channel.rs` | `TokioTcpTransport::new(runtime: tokio::runtime::Handle) -> Self`. Runs waits and file operations on an I/O-enabled Tokio runtime |

### Port contract

Trait objects are `Send + Sync`. Identifiers, request values, events, and errors live in their respective defining modules. A returned `Result<(), IoError>` below indicates whether the request was accepted. Every accepted asynchronous request pairs with exactly one completion: success, failure, or cancellation. Callers process synchronous return values in the same turn.

| Type | Proposed signature |
| --- | --- |
| `TcpTransport` | `open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError>`, `open_file(&self, path: &FilePath) -> Result<Box<dyn FileTransferChannel>, IoError>`. Default `open_file` returns `Unsupported` |
| `IoSelector` | `bind(&self, key: ChannelKey, op: OperationId, request: ListenRequest) -> Result<Box<dyn TcpListenerChannel>, IoError>`, `connect(&self, key: ChannelKey, op: OperationId, request: ConnectRequest) -> Result<Box<dyn TcpStreamChannel>, IoError>`, `finish_connect(&self, key: ChannelKey, op: OperationId) -> Result<(), IoError>`. Connect confirmation notifies `Connected`, `ConnectFailed`, or `ConnectPending` |
| `IoSelector` | `take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>>`, `adopt(&self, key: ChannelKey, op: OperationId, stream: Box<dyn AcceptedTcpStream>, options: SocketOptions) -> Result<Box<dyn TcpStreamChannel>, IoError>`, `set_interest(&self, key: ChannelKey, kind: Interest, op: Option<OperationId>) -> Result<(), IoError>`, `cancel_and_close(&self, key: ChannelKey, mode: CloseMode)`, `shutdown(&self)` |
| `TcpListenerChannel` | `accept(&self, op: OperationId, mode: AcceptMode) -> Result<(), IoError>` and `cancel_accept(&self, op: OperationId)`. Success delivers one socket's `AcceptedId`. `Wait` waits for readiness; `Try` notifies `WouldBlock` if no socket is immediately ready |
| `TcpStreamChannel` | `try_read(&mut self, dst: &mut [u8]) -> Result<usize, IoError>`, `try_write(&mut self, src: &[u8]) -> Result<usize, IoError>`, `shutdown_write(&mut self) -> Result<(), IoError>` |
| `IoEventSink` | `post(&self, event: IoEvent)`. Enqueues a value into the mailbox. Never takes sockets, actor contexts, or user callbacks |
| `FileTransferChannel` | `read_chunk(&mut self, offset: u64, dst: &mut [u8]) -> Result<usize, IoError>`. Reads only within the reserved range. May block. Closes the file on `Drop` |

`ChannelKey` contains selector, slot, and generation. `OperationId` is never reused within a registration. Completion notifications carry `Bound`, `Connected`, connect failure, `Accepted`, accept failure or cancellation, and `Closed`. `Ready(Read/Write, op)` reflects readiness at notification time, so the next call may still return `WouldBlock`. Never pass an empty buffer to `try_read`, so received byte counts remain distinct from 0-byte EOF. Treat an abnormal 0-byte return on a non-empty write as `WriteZero` and close the connection. Treat standard non-blocking waits as `WouldBlock`. `IoError` carries kind, phase, and diagnostic OS error code and description; never branch on OS error strings.

`bind`, `connect`, and `adopt` return a handle and notify the resolved address once ready. If a failure prevents returning a handle, close any partially allocated resources before returning. Handles are control proxies; the selector owns the native socket lifetime. The originating selector owns an `AcceptedId` socket until taken. `take_accepted` is one-shot, after which `adopt` or `Drop` takes ownership. Transfer sockets only between selectors of the same transport. Closing a listener closes any unclaimed accepted sockets. Never store accepted sockets or OS handles inside a shared `Message` payload. [`Message` ownership][message]

`set_interest` arms a single notification per kind. Pass `None` to disarm, and use a new operation ID when changing an armed interest of the same kind. For read readiness within the same generation, do not discard notifications with older operation IDs; the kernel decides based on the suspended flag at processing time (upstream `ChannelReadable` carries no operation ID; see [Pull mode accept credit, read interest, and read budget](#pull-mode-accept-credit-read-interest-and-read-budget)). Close proceeds in order: disarm interests, complete in-flight operations using the socket, then drop the OS handle. Emit `Closed(key)` once afterward. Late completions from an earlier generation never affect a new registration. Duplicate closes coalesce into the same teardown. If the actor stops and the completion target disappears, the selector still reclaims resources. [`SelectionHandler.scala:202-238,255-279`][selection-register]

### Actor API and configuration

| Public type | Signature or messages |
| --- | --- |
| `IoExtension` | `trait IoExtension: Extension { fn manager(&self) -> ActorRef; }`. `manager<E: ExtensionId>(system: &mut ActorSystem, id: &E) -> Result<ActorRef, ExtensionError> where E::Ext: IoExtension` in `io_extension.rs` delegates to `register_extension` |
| `TcpExtensionId`, `TcpExt` | `TcpExtensionId::new(settings: TcpSettings, transport: Box<dyn TcpTransport>) -> Self`. Initializes once per type. `TcpExt::manager(&self) -> ActorRef` returns `/system/IO-TCP` |
| `TcpSettings` | `TcpSettings::try_new(config: TcpSettingsConfig) -> Result<Self, TcpSettingsError>`. Validates formats and ranges before spawning workers |
| `TcpCommand` | `Bind { handler: ActorRef, local: SocketAddr, backlog: i32, options: SocketOptions, pull_mode: bool }`, `Connect { remote: TcpEndpoint, local: Option<SocketAddr>, options: SocketOptions, timeout: Option<Duration>, pull_mode: bool }`, `Register { handler: ActorRef, keep_open_on_peer_closed: bool, use_resume_writing: bool }` |
| `TcpCommand` (cont.) | `Unbind`, `ResumeAccepting { batch_size: i32 }`, `SuspendReading`, `ResumeReading`, `Write(WriteCommand)`, `ResumeWriting`, `Close`, `ConfirmedClose`, `Abort` |
| `WriteCommand`, `WriteAck` | `Bytes { data: ByteString, ack: WriteAck }`, `Path(WritePath)`, `Compound(Vec<WriteElement>)`. `WritePath::try_new(path: FilePath, position: u64, count: NonZeroU64, ack: WriteAck) -> Result<Self, WriteRangeError>`. `WriteAck::Ack(Message)` replies with that payload, and `NoAck(Option<Message>)` holds a correlation token for failure notices |
| `TcpEvent`, `ConnectionClosed` | `Bound(SocketAddr)`, `Unbound`, `Connected { remote: SocketAddr, local: SocketAddr }`, `Received(ByteString)`, `CommandFailed { command: Message, cause: Option<IoError> }`, `WritingResumed`, and `ConnectionClosed` variants `Closed`, `Aborted`, `ConfirmedClosed`, `PeerClosed`, `ErrorClosed(IoError)` |

Send commands via `ActorRef::tell(command, sender)`. The manager actor handles `Bind` and `Connect`. The sender of `Bound` is the listener, and the sender of `Connected` is the connection. On failure, clone the received `Message` to preserve payload identity. Numeric endpoints use `core::net::SocketAddr`. Hostname `TcpEndpoint` values resolve through a kernel injection point that returns resolved addresses; tests return deterministic results and real DNS integration follows #1758. Numeric address connections bypass the resolver. Unresolved hostnames in Pekko are resolved before connecting and count toward the connection timeout. [`TcpManager.scala:61-69`][tcp-manager], [`TcpOutgoingConnection.scala:74-108`][tcp-outgoing-resolve]

Map configuration values to `pekko.io.tcp.*` keys and validate from typed settings like [`DnsSettingsConfig`][dns-settings]. HOCON parsing stays in the host config layer. Timers use kernel `ActorContext::set_receive_timeout` and the scheduler. Tag timer notifications with the connection generation so stale timers never fire after registration or close. [`Tcp.scala:611-651`][tcp-settings], [`ActorContext::set_receive_timeout`][receive-timeout]

| Key | Pekko default and implementation rules |
| --- | --- |
| `nr-of-selectors`, `max-channels`, `selector-association-retries` | `1`, `256000` or `unlimited`, `10`. Selector count and finite channel cap must be positive; retries must be non-negative |
| `batch-accept-limit`, `direct-buffer-size`, `direct-buffer-pool-limit` | `10`, `128 KiB`, `1000`. `batch-accept-limit` must be positive; `direct-buffer-size` and pool limit must be non-negative (pool limit 0 disables reuse) |
| `register-timeout`, `max-received-message-size`, `trace-logging` | `5s`, `unlimited`, `off`. `register-timeout` may be `infinite`. A finite read limit must be non-negative and caps bytes read per turn |
| `selector-dispatcher`, `worker-dispatcher`, `management-dispatcher` | `pekko.io.pinned-dispatcher`, `pekko.actor.internal-dispatcher`, `pekko.actor.internal-dispatcher`. std selector runs on a dedicated thread. Tokio uses the configured I/O runtime. Worker and manager use existing name resolution |
| `file-io-dispatcher`, `file-io-transferTo-limit` | `pekko.actor.default-blocking-io-dispatcher`, `512 KiB` or `unlimited`. Dispatch file reads to the configured blocking executor |
| `finish-connect-retries`, `windows-connection-abort-workaround-enabled` | `5`, `off`. `finish-connect-retries` must be positive. Parse Windows `on/off/auto` values, and decide `on/auto` RST detection scope after checking real sockets |

Pekko's `getIntBytes` allows `0` for `direct-buffer-size`, `max-received-message-size`, and `file-io-transferTo-limit` (`Tcp.scala:619,625-634,646-651`). Rejecting `0` outright during settings validation is ruled out because it changes Pekko's behavior. If zero-byte edge cases (such as zero progress or avoiding empty-buffer reads) leave compatibility gaps, handle them as escalation items rather than design options. `Bind` defaults to backlog `100` and `pull_mode = false`. `Connect` has optional local address and timeout and `pull_mode = false`. `Register` defaults to `keep_open_on_peer_closed = false` and `use_resume_writing = true`. Internal and blocking dispatchers from #1511 already exist. The std selector thread satisfies default pinned behavior. Never accept and silently ignore an arbitrary `selector-dispatcher` name; return a startup config error when no matching host setup exists. [`reference.conf:982-1077`][defaults], [`Tcp.scala:133-187`][commands], [built-in dispatchers][dispatchers]

### Phases for applying socket options

Pass options as an ordered list of values. The adaptor applies them at each phase and returns `Unsupported` for explicit options it cannot support. `ReceiveBufferSize` and `SendBufferSize` are positive; `TrafficClass` is `u8`. Apply multiple entries for the same phase in input order. Complete post-connect options before emitting success notifications. [`Inet.scala:37-81,110-169`][inet], [`Tcp.scala:67-103`][tcp-options]

| Phase | Values applied and failure behavior |
| --- | --- |
| Before listener bind and before outgoing connect | `ReceiveBufferSize`, `ReuseAddress`, `ReusePort`. Optional outgoing local bind follows this phase. Failure replies `CommandFailed` with the original `Bind` or `Connect` and reclaims resources |
| After listener bind | Reserve a phase equivalent to `SocketOptionV2.afterBind`. None of the standard TCP options in this table act after bind |
| After outgoing connect and during incoming adopt | Attempt default `TcpNoDelay(true)`, then apply explicit `SendBufferSize`, `TrafficClass`, `KeepAlive`, `OOBInline`, and `TcpNoDelay`. As in upstream, log and continue if default `TcpNoDelay` fails. Do not reapply pre-bind options to accepted sockets |

Pekko also runs user-defined hooks that receive raw JVM sockets. The Rust design exposes phases and option values, and verifies hook failure and cleanup with a test adaptor that fails at the same phases. **Decided (#3745, 2026-12-30):** `Bind` and `Connect` take the standard options and apply them by phase. Hooks for a raw socket belong to the extension points of each host. [`TcpListener.scala:64-93`][listener-bind], [`TcpConnection.scala:220-246`][complete-connect], [`TcpIntegrationSpec.scala:188-207`][integration-spec]

## Readiness waiting and socket ownership

Pekko's selector clears an interest before notifying readiness. When both read and write are ready in the same poll, write is dispatched first. Fraktor follows the same rule: one notification per armed interest, dispatching write before read when both fire together. A `Write` that can progress in the receive turn is attempted immediately and occupies the pending slot only if bytes remain unwritten. Offloading every write to a worker would reject the next `Write` until completion even when the first write finished immediately. [`SelectionHandler.scala:161-197`][selection-ready], [`TcpConnection.scala:159-183,475-504`][connection-write]

| Approach | Waiting and shutdown | Dependencies and constraints |
| --- | --- | --- |
| Periodic polling on `std::net` | Retries `WouldBlock` sockets on each wakeup. Needs extra machinery for connect completion, writability, and shutdown | `std::net` alone lacks non-blocking connect with local bind, custom backlog, and several pre-bind socket options. Also scans all waiting sockets every cycle |
| Direct `libc` and `windows-sys` | Waits with `kqueue` on Apple hosts, `WSAPoll` on Windows, and `poll` elsewhere, and wakes on control queue updates. The std adaptor is built this way. `poll` on macOS refuses more than 10,240 sockets, so it is not used there | Zero new dependencies, but requires maintaining wakeups, interest disarming, socket lifetimes, and per-OS error classification manually. Existing deps are in [std manifest][std-manifest] |
| **std recommendation:** `socket2` and `polling` | Waits on non-blocking sockets on one thread per selector and wakes the control queue via `Poller::notify`. Actor reads and writes use `std::net` non-blocking I/O | `socket2` handles pre-connect/pre-bind options and linger. `polling` absorbs epoll, kqueue, and Windows differences. To satisfy `add` safety invariants, only the registration owner drops sockets, and only after `delete` completes. [`socket2` Socket API][socket2], [`polling` registration contract][polling] |
| **Tokio recommendation:** add `net` feature to existing runtime | Waits on `TcpListener` accept for one request. Continues batch accepts with one `poll_accept`, yielding on `Pending`. Stream waits use `ready`. Reads and writes try `try_io` first, falling back to the bypass below only when readiness is unrecorded | Configure via `socket2` before connect and convert with `TcpSocket::from_std_stream`, then use the Tokio-registered stream. Tokio I/O tasks handle cancellation and join. [Tokio connect API][tokio-socket], [Tokio readiness API][tokio-stream] |

Do not add `mio` to std. Forbid `parking_lot` in the TCP dependency graph of both adaptors. Inspect indirect dependencies pulled in by Tokio's `net` feature in W5. Restrict new dependencies to host networking, and include per-OS `cargo tree -e normal,features` output and chosen crate versions in the W4 and W5 PRs. Compared to direct OS APIs, this choice keeps OS readiness differences and shutdown handling testable inside a single adaptor.

A macOS loopback check at design time confirmed that on an idle connection, write is ready while read returns `WouldBlock`. When one side shuts down writes, the peer reads remaining data followed by EOF while continuing to send in the reverse direction. This supports arming waits only for requested operations and separating half-close directions. Real-socket tests in W4 and W5 verify readiness and shutdown on both Rust adaptors.

Tokio's `try_io` returns `WouldBlock` without invoking a syscall when no readiness is recorded (tokio 1.54.1 `src/runtime/io/registration.rs:194-213`). To keep the contract that the actor attempts read/write in its receive turn, perform one direct non-blocking syscall on the same socket in that case (bypass). When `try_io` does invoke the syscall, use its result. A real `WouldBlock` on a stale ready state clears the readiness record inside `try_io`. The bypass does not modify the record. Readiness is absent only before any notification arrives or after a real `WouldBlock` inside `try_io` cleared it. Clearing checks the notification tick, so readiness arriving afterward is not erased (`src/runtime/io/scheduled_io.rs:218-239,372-377`). On epoll and kqueue edge-triggered registrations, data or EOF arriving after clearing triggers a new notification. On Windows and `poll(2)`, mio re-arms registration on `WouldBlock` inside `try_io` (mio 1.2.5 `src/sys/windows/mod.rs:84-99`, `src/sys/unix/selector/registered_io_source.rs:67-83`), so waiting stays armed while readiness is absent. Thus leftover bytes or EOF after a short bypass read still trigger the next wait notification. A `WouldBlock` from the bypass arms read or write interest, while a positive result leaves existing interest untouched (pull-mode retained interest follows [Pull mode accept credit, read interest, and read budget](#pull-mode-accept-credit-read-interest-and-read-budget)). Because mio expects all I/O to go through `do_io` (`src/io_source.rs:30-36`), this bypass sits outside mio's stated assumption. Verify the exact tokio and mio versions adopted in W5 and re-verify with W5 missed-event tests on every version bump. W5 also sends consecutive small writes before any readiness notification to confirm no spurious `CommandFailed` occurs when both fit in the socket buffer. Direct socket writes handle `SIGPIPE` inside the host adaptor. [`TcpStream::try_io`][tokio-try-io]

In std, the reactor holds strong references to sockets and registrations. Reads and writes borrow the socket only for the non-blocking syscall. Drop the socket after `delete`, and check the registration generation on wait keys so late events never hit a new registration. If `delete` fails and cannot disarm active monitoring, stop that reactor to release monitoring before dropping the socket. In Tokio, keep at most one read wait and one write wait per connection. Cancellable tasks own `accept` and connect waits and release handles on runtime shutdown. Neither adaptor blocks actors on join. Drop unstarted requests; in-flight operations close their handles as they unwind.

Selectors never hold strong actor references. The kernel delivers notifications to mailboxes via `WeakActorRef`. Inside `LockCell::with` or host locks, move values and handles only. Execute `tell`, wakes, user code, and `Drop` of external values after releasing the lock. Record operation IDs and state before calling out so synchronous reentrancy sees accepted operations. Separate actor state updates from side effects, feeding effect failures back into the same state machine. [`WeakActorRef::upgrade`][weak-actor], [`LockCell`][lock-cell]

## Actor state transitions

### Capacity reservation, listening, and connection setup

1. `TcpManager` preserves the original `Message` and sender and forwards them to `SelectionHandler`. Separate physical reactor count from per-logical-selector capacity. When capacity is finite, each logical selector has limit `max(1, max_channels / nr_of_selectors)`. Each listener, incoming connection, and outgoing connection consumes 1 slot. If the first selector is full, retry selector selection up to the configured retry count. Follow Pekko's random selection and fix the selection sequence in tests to hit boundary cases. Overall `max_channels` is a soft cap due to this rounding. [`Tcp.scala:636-638`][tcp-settings], [`SelectionHandler.scala:111-128,367-384`][selection-capacity]
2. Reserve a free slot before spawning a child. If registration fails, reply failure to the original request and close the handle. A failed accept registration closes the accepted socket. Pekko releases slots on child `Terminated` (`SelectionHandler.scala:327-337,367-384`). The Rust design completes cancellation and deregistration before child termination to free the slot; if any timing gap remains between `Terminated` and physical socket teardown on immediate re-allocation, treat it as an escalation item rather than a design option. [`SelectionHandler.scala:327-337,367-384`][selection-capacity], [`TcpListener.scala:113-118`][listener-accept]
3. After applying pre-bind options and completing registration, the listener replies `Bound` to the bind requester. Port 0 reports the actual bound port. `Unbind` cancels accepts, waits for `Closed(key)`, replies `Unbound` to the requester, and stops the listener. Existing established connections remain usable after unbind. If the bind handler stops, the listener stops. [`TcpListener.scala:59-133`][listener-bind]
4. Incoming connections register the accepted socket. Outgoing connections apply pre-connect options, perform optional local bind, resolve hostnames if needed, and connect. `ConnectPending` applies only when readiness was observed but connect confirmation is still incomplete; decrement remaining retries and schedule `finish_connect` again with Pekko's 1 ms timer. Refusal, exhausted retries, or connect timeout replies `CommandFailed(Connect)`. Watch the outgoing commander or incoming bind handler until `Connected`. [`TcpIncomingConnection.scala:30-45`][tcp-incoming], [`TcpOutgoingConnection.scala:52-62,74-152`][tcp-outgoing]
5. Apply post-connect options, reply `Connected`, and enter `AwaitingRegister`. On `Register`, cancel the receive timeout and switch watch target to the registered handler. If the timeout expires without registration, stop and abort-close the socket. Because the original `Connect` already succeeded, timeout is observed via DeathWatch and peer socket teardown. Accept `Close`, `ConfirmedClose`, and `Abort` even before registration. On child failure, stop rather than restart so sockets are never inherited across restarts. [`TcpConnection.scala:74-107,220-246,404-437`][connection-register]

### Pull mode accept credit, read interest, and read budget

| Input or state | Credit update and observed result |
| --- | --- |
| Push listener | Starts at `batch_accept_limit`. Issues the first accept with `Wait` and subsequent accepts in the batch with `Try`. Resets to the default limit and waits once the batch finishes or returns `WouldBlock` |
| Pull listener | Starts at 0. `ResumeAccepting(n)` replaces credit with `max(n, 0)`. Each successful accept decrements by 1 and does not refund on adopt capacity rejection. `WouldBlock` preserves credit. `ResumeAccepting` replaces rather than adds |
| `ResumeAccepting` or `Unbind` during in-flight accept | At most one accept is in flight. A completion arriving after replacement consumes from the current credit. Replacing with 0 cancels the wait. A connection that was already accepted waits for the next credit, as it waits in the backlog upstream, and closes with the listener. Unbinding closes every connection that waits. Lock down this ordering in Quint and MBT as a race absent from upstream synchronous accept |
| `ResumeReading` and `SuspendReading` before `Register` | In pull mode, clears or sets the suspended flag (starts suspended; repeated sends do not accumulate). Never reads before `Register`. If unsuspended at `Register`, performs one read. Push mode clears the suspended flag at `Register` and begins reading (`TcpConnection.scala:53,84-97`) |
| Unsuspended read after `Register` | Reads up to `min(buffer_size, remaining_budget)` bytes and sends `Received` for each positive read. Push mode keeps reading up to the turn budget while reads fill the buffer, waits on a short read or `WouldBlock`, and yields to the next turn via a self-message when the budget is spent |
| Single pull-mode read (`ResumeReading` or unsuspended `Ready(Read)`) | Reads once. A full or short positive read emits one `Received` without arming new interest. It does not cancel read interest armed by an earlier `WouldBlock`; when that notification arrives while unsuspended, the actor reads once more. If a first `ResumeReading` hits `WouldBlock` and a second `ResumeReading` reads data, subsequent data arrives via notification without another `ResumeReading`. `WouldBlock` and spurious ready arm read interest. Only delivering a notification or `SuspendReading` disarms it. EOF transitions to half-close. Each `ResumeReading` reads immediately once and does not queue future reads (`TcpConnection.scala:249-256,263-296`, `SelectionHandler.scala:168-177`) |
| `SuspendReading` and in-flight notifications | Sets the suspended flag and disarms read interest. A `Ready(Read)` processed while suspended triggers zero syscalls (`TcpConnectionSpec.scala:363`). A notification sent before disarming and processed after `ResumeReading` reads once because reading is unsuspended, matching upstream. Do not drop same-generation `Ready(Read)` by operation ID; decide using the suspended flag at processing time. Because reads execute inside actor receive turns, stale notifications never carry pre-read data |

An accepted socket that arrives after `ResumeAccepting(0)` is a Rust-specific race. The host keeps the socket until the listener takes it, so no user sees a connection without a credit, and no client loses one that upstream would leave in the backlog. The W3 contract verifies both, and the cleanup when the listener ends. When `ResumeAccepting` arrives at a push listener, upstream temporarily overrides the batch size and returns to the default batch after the next accept turn. [`TcpListener.scala:64-75,104-152`][listener-accept], [`TcpConnection.scala:74-96,249-306`][connection-read]

### Single pending write and ACKs

`WriteState` holds the single pending command, bytes written so far, the suspended flag, and the `ResumeWriting` waiter. The kernel owns the byte buffers and reply addresses. Large `Write` commands advance in buffer-sized chunks; short writes and `WouldBlock` retain the remainder and re-arm write interest. Any subsequent `Write` (including empty writes) is rejected while one is pending, returning `CommandFailed` with the original request. When `use_resume_writing = true`, the first backpressure failure suspends writing, and writing stays suspended after draining until `ResumeWriting` arrives. When `false`, writes resume as soon as the pending slot clears. [`TcpConnection.scala:159-206`][connection-write], [`TcpConnection.scala:439-504`][connection-buffer-write]

`ResumeWriting` clears suspension. If no write is pending, reply `WritingResumed` immediately; otherwise register the first waiter and fail a second concurrent request. Notify the waiter once when the pending write drains. This assumes a single writer; upstream has no slot-reservation mechanism after `WritingResumed` for multiple writers with `use_resume_writing = true`. [`TcpConnection.scala:184-199`][connection-write]

`CompoundWrite` is accepted as one pending command and sends its elements in order. Even when partial writes span multiple turns, emit each element's ACK once to its sender as soon as the OS accepts all bytes of that element. Empty elements with an ACK reply immediately when their turn arrives; `NoAck` never replies even with a token. ACK signals handoff to the OS. Use `CommandFailed` for rejected commands and `ErrorClosed` for post-acceptance I/O errors. [`Tcp.scala:256-268,321-412`][tcp-write], [`TcpConnection.scala:439-504`][connection-buffer-write]

### Half-close and termination notices

| State and input | Transition and notification |
| --- | --- |
| `Close` while open | Drain pending writes through their ACKs, then deregister and close. Notify `Closed` to both handler and requester |
| `ConfirmedClose` while open | Drain pending writes, call `shutdown_write` to send FIN, and enter `AwaitingPeerFin`. After peer EOF, deregister, close, and notify `ConfirmedClosed`. If peer EOF was already observed, close without waiting. Include socket errors on shutdown that upstream treats as peer closure in compatibility tests |
| Peer sends EOF first | If `keep_open_on_peer_closed = true`, notify `PeerClosed` once, stop reading, and keep writing open; later `Close` or `ConfirmedClose` emits its own completion notice. Under the default `false`, drain remaining writes and finish with `PeerClosed` |
| Peer EOF while draining writes | Upstream reapplies `handleClose(PeerClosed)`. With keep-open false, emit `PeerClosed` after draining. With keep-open true, emit `PeerClosed` and return to writable state. Pin this race against an earlier close request as a dedicated test case |
| `Close` in `AwaitingPeerFin` | End the wait and emit `Closed`, notifying the earlier confirmed-close requester as in upstream |
| `Abort`, `RST`, or I/O error | `Abort` skips draining, attempts `SO_LINGER = 0`, deregisters and closes, and emits `Aborted`. Peer RST and similar errors emit `ErrorClosed`. Neither sends success ACKs for unfinished writes |
| Handler or commander stops, or system shuts down | Unwatch and reclaim registration according to state. Once an explicit close enters draining, draining may continue even if the handler stops first. Resource cleanup continues even when interested actors are gone |

Handle `SuspendReading` and `ResumeReading` in `AwaitingPeerFin` as well. Send termination notices after deregistration completes. Deduplicate notices when the same actor is handler, close requester, and pending write sender. A connection that emitted `PeerClosed` with keep-open enabled can receive one subsequent terminal notice. Preserve the distinction between connect failure causes and real-socket EOF/RST in types. [`TcpConnection.scala:118-157,292-306,315-433`][connection-close]

### Buffers and WritePath

`BufferPool` is shared on the extension and retains up to `direct-buffer-pool-limit` fixed-size `Box<[u8]>` buffers in LIFO order. Allocate outside the lock when empty. The limit bounds idle cached buffers, not checked-out leases. `BufferLease` preserves initialization and length invariants and has a single owner at a time across reads, in-progress writes, or file-read requests. `Received` `ByteString` values remain immutable after returning the lease. Explicit return and `Drop` run the same one-shot release path. When the pool is full or shut down, drop returned buffers outside the lock. [`DirectByteBufferPool.scala:38-82`][pool], [`ByteString::from_array`][bytes]

`WritePath` checks `position + count` for overflow. Define Port `FilePath` initially as UTF-8 and keep OS path types inside host adaptors. Resolve the file dispatcher via existing internal config and run file open, read, and close on the configured blocking executor. The connection tracks remaining file bytes and at most one in-flight chunk; file code never borrows the socket. Chunk size is the smaller of the transfer limit and the available buffer length. Do not request the next chunk until the current one finishes writing. On abort, stop requesting further chunks without blocking on completion, and let each owner reclaim its in-flight file or buffer. Match chunk completions by operation ID and never emit ACKs after close.

Hosts without file transfer capability return `CommandFailed(WritePath)` with `Unsupported`. When a `CompoundWrite` contains a file element, check capability at acceptance so rejecting it never transmits earlier elements. Map post-acceptance file read errors to `ErrorClosed`, matching upstream `WriteFileFailed` (`TcpConnection.scala:545-547`). Switching early EOF within the requested range directly to `ErrorClosed` is ruled out because it diverges from Pekko's behavior. Upstream retries via `UpdatePendingWriteAndThen` when `FileChannel.transferTo` leaves bytes remaining (`TcpConnection.scala:534-544`), so treat early-EOF retry termination and `WritingResumed` on file completion as escalation items rather than design options. [`Tcp.scala:374-387`][tcp-write], [`TcpConnection.scala:201-206,506-547`][connection-file]

## Formal verification and real-path MBT

### Proving pure transitions in Lean 4

Place Rust value types and pure transition functions that decide next state and effect kinds in `kernel-domain`. For example, `ReadState::on_result(&mut self, signal: ReadSignal) -> ReadDecision` decides notification and re-arming while kernel performs the actual read, and `WriteState::advance(&mut self, written: u64) -> Result<WriteDecision, WriteProgressError>` tracks lengths and cursors. Exclude raw buffers, `ActorRef`, `IoError` diagnostic strings, I/O, and locks from proved types. The connection actor owns per-incarnation state and reclaims all connection resources together on termination or failure; sockets are never carried across restarts. [`fraktor-actor-domain/src/lib.rs:17-26`][domain-lib], [Lean 4 / Aeneas Guide][lean-guide]

The names below are candidate names for Quint actions and invariants at implementation time. Verify each `.qnt` spec first, translate its pre/postconditions into `Spec.lean`, and prove them against Charon/Aeneas extractions.

| Wave and model | Lean 4 proof obligations |
| --- | --- |
| W1 `SelectorCapacity` | `reserve`/`release` preserve `live + closing <= limit`. Every failure and cancellation decrements the reservation once. Full-selector retries decrement remaining attempts monotonically. Releasing a stale generation is a no-op |
| W1 `BufferPoolState` | `acquire` uniquely chooses reuse or fresh allocation. Failed fresh allocation restores counts. `release` preserves `cached <= limit`. Empty, full, and zero-limit pools never underflow or overflow. Counts are conserved from checkout to return, and drops decrement accordingly |
| W2 `ConnectionPhase` | Accepts `Register` only after `Connected`. A generation settled as success, failure, or timeout never settles twice. Terminal states never return to writing |
| W2 `WriteState` | At most one pending write. Preserves `accepted + remaining = length` with monotonic in-bounds progress. Emits ACK once per completed element and never emits success ACK for `NoAck`, rejection, or abort. Never skips unprocessed elements. At most one `ResumeWriting` waiter; emits `WritingResumed` only when empty |
| W3 `AcceptCredit`, `ReadGate`, `ReadBudget` | Accept credit stays at or below the replaced value, decrements by 1 on success, and stays unchanged on `WouldBlock`. `ReadGate` has the mode and the suspended flag, `ReadBudget` says what follows a part, and the registration has the read interest. Reads occur only after registration while unsuspended. In pull mode, only `WouldBlock` arms interest; positive reads neither arm nor clear existing interest. Only notifications and `SuspendReading` clear interest. `Ready(Read)` while suspended is a no-op |
| W3 `HalfClose` | Outbound shutdown happens only after draining. Proves terminal conditions whether EOF arrives first or second. Keep-open allows writes after reads end. Abort stops remaining writes, and a generation settles terminally at most once |
| W6 File range and write progress | `offset + remaining` stays within the validated range. Separates chunk read completion from socket write completion so partial writes, failures, or stale operation IDs never emit premature ACKs |

Register added pure transitions in that wave's PR with one file per target under `tools/lean/targets/<Name>.json` (do not edit `tools/lean/lakefile.lean` or `.github/workflows/lean-verify.yml`). Planned targets: `IoSelection`, `IoBufferPool`, `TcpConnection` (with the pull mode), `TcpHalfClose`, `TcpWritePath`. Pass criteria: zero diff on re-extraction, zero `sorry` in `lake build`, and zero `sorryAx` or extra axioms in `Axioms.lean` `#print axioms`. Run verification through `tools/lean/scripts/build.sh`. OS notification delivery, Future cancellation, `Drop` execution, and actor lifetimes are verified with Quint and MBT. [Lean 4 / Aeneas Guide][lean-guide], [`scripts/check_pr.sh:59-151`][full-check]

### Connecting Quint actions one-to-one to production entry points

Write Pekko-equivalent actions from the tagged implementation and specs, annotating each action with upstream `file:line`. Document Rust resource-lifetime actions and their rationale in `.qnt` and the PR body. Store kernel specs under `crates/actor/bundle/specs/` and replay tests in each crate's `tests/<name>_mbt_test.rs`. Where a test drives private kernel types, replay it as a source test in `tools/kernel-source-tests`. [Testing and Verification Guide][testing-guide], [MBT Definition and Gate][mbt-guide]

| Wave, `.qnt` -> Rust replay | Actions and production observations compared | Initial finite-model bounds and negative controls |
| --- | --- | --- |
| W1 `io_selection` -> `io_selection_mbt_test` | `reserve, ready, disarm, cancel, closed, ownerStops, lateReady`. Production `SelectionHandler` receives, Port calls, generation, slots, notification counts | 2 selectors, 2 slots each, 2 generations, 2 retries. Mutant ignoring disarm is caught on re-notification after an old `ready` |
| W1 `io_buffer_pool` -> `io_buffer_pool_mbt_test` | `acquire, allocateFails, release, drop, shutdown`. Production `BufferPool` and lease handoff, checkout/reuse/drop counts | Limit 0..2, 3 leases. Mutant caching when full is caught on the final `release` |
| W2 `tcp_connection` -> `tcp_connection_mbt_test` | `bind, connect, accept, connected, register, timeout, write, writeReady, resumeWriting, close, abort, error, terminated`. Send messages to production `IO(Tcp)` manager and children; compare pending slot, write offset, sender, events | 2 connections, 2 writers, 3-element compound, 0..3 byte elements, 2 retries. Mutant ACKing early on short write is caught at `writeReady` |
| W3 `tcp_pull_mode` -> `tcp_pull_mode_mbt_test` | `arrive, resumeAccepting, acceptBreaks, unbind, register, resumeReading, suspendReading, peerSends, peerCloses`, and the orders in which a command overtakes the notice of the host. `nextTurn, resumeAcceptingBetweenTurns, unbindBetweenTurns` have the turn boundary of a push listener that was told to accept none. Compare the pending accept, the connections that wait, run and were dropped, the read interest, the unread bytes and the answers | 1 listener, 1..2 places, accept credit -1..3, 0..3 unread bytes. Eight mutants, among them one that adds credits, one that loses a connection with its credit, one that reads on without a request, and two that accept in the turn that a push listener has to skip |
| `tcp_half_close` -> `tcp_half_close_mbt_test` | `eof, confirmedClose, localFin, peerFin`. Compare socket shutdown and notifications | Mutant not waiting for EOF after FIN is caught at `localFin` |
| W4 `std_tcp_selector` -> `std_tcp_selector_mbt_test` | `add, arm, wake, dispatch, delete, completed, dropOwner`. Run production std selector with a wait-controlled test Port or loopback; compare notifications and OS handle lifetimes | 2 registrations, 1 read/write wait each, 1 reentrant notification. Mutant emitting closed before disarm is caught at `completed` |
| W5 `tokio_tcp_bridge` -> `tokio_tcp_bridge_mbt_test` | `spawn, poll, cancel, dropBeforePoll, deliver, stopRuntime`. Run production bridge on a real Tokio runtime; compare task launch, completion/cancellation, resource reclamation | 2 connections, 1 task per op kind, 2 generations. Mutant dropping completion notice on unpolled task is caught at `dropBeforePoll` |
| W6 `tcp_write_path` -> `tcp_write_path_mbt_test` | `startFile, readChunk, partialWrite, complete, fail, abort, lateFileDone`. Compare production `TcpConnection` file state, original write and ACK, post-close cleanup | 1 file, 2 chunks, 0..3 bytes remaining, 2 generations. Mutant emitting ACK after close is caught at `lateFileDone` |

The test transport controls only Port return values, notifications, and time; the replay drives production actors or adaptors. If file adaptors add new state or concurrency in W6, add file actions to each host's existing `.qnt` and replay in the same wave. Replays compare state and outputs at every step and fail on unhandled actions. Register positive replays and negative controls in `mbt-replays/`, run mappings in `ledger/mbt-targets/`, and verification bounds in `quint-verify/`. Drive stateful `io-adaptor` files on the real path and link them in `target_files`. [Example registration `dispatcher-inheritance.json`][mbt-example]

| Rust-specific abnormal transition | Input ordering and observed result |
| --- | --- |
| `in-flight` / `deferred` | Accept accepted -> unbind -> accept completes, or file read starts -> abort -> file completes. Owner discards the result once, neither `Connected` nor ACK increments, and the slot is not reused until deregistration finishes |
| Unfinished `Drop` | Drop a bind/connect Future before first poll, or stop the receiver before notification. Reclaimed counts for slots, wait tasks, files, and buffers match acquired counts, and stale keys never recreate state |
| Callback reentrancy | Request deregistration inside a readiness callback and re-enter from `Drop` of a released value. Drops run outside locks, observe already-committed state, and trigger zero double closes or duplicate notices. Cycle tests verify `Weak::upgrade().is_none()` after stop and completion |

Record exploration step counts and unexplored scope alongside model bounds in each `quint-verify` entry. OS timing distributions, real byte payloads, FD implementations, and connection counts above model bounds are abstracted out of finite MBT and covered by real-socket and real-file tests. Exercise every action at least once and record the first diverging action and value per mutant. Follow [Quint acceptance criteria in the Testing Guide][testing-guide].

## Full upstream spec mapping

Scope is the 6 nodes listed in #1756 directly under `actor-tests/src/test/scala/org/apache/pekko/io/`, totaling **65 cases**: 64 `in` declarations and 1 `ignore` declaration (some `in` cases mark themselves `pending` at runtime). `TcpConnectionSpec` alone has 36 `in` and 1 `ignore`. `TcpIntegrationSpecSupport.scala` is a test helper with zero standalone cases. Specs using TCP from Stream, Remote, and DNS clients are tracked in their respective features. All 6 nodes are currently `unported` with unset `cases.total`. [`ledger/nodes.yaml:2004`][ledger-cleaner], [`:2315`][ledger-capacity], [`:3953`][ledger-inet], [`:6198`][ledger-tcp]

The Wave column gives the first wave that verifies each behavior; real-socket parity is checked in W4 and W5 contract suites. Line numbers point to case declarations. Reproduce the count with:

~~~bash
pekko_checkout="${pekko_checkout:-./pekko}"
for spec in CapacityLimitSpec InetSocketOptionSpec TcpConnectionSpec TcpIntegrationSpec TcpListenerSpec ByteBufferCleanerSpec; do
  git -C "$pekko_checkout" show "v2.0.0:actor-tests/src/test/scala/org/apache/pekko/io/$spec.scala" |
    rg -n '^[[:space:]]*"[^"]+" (in|ignore)([[:space:]]|$)'
done
~~~

### CapacityLimitSpec, InetSocketOptionSpec, and ByteBufferCleanerSpec

| Upstream | Wave | Observation reproduced in Rust |
| --- | --- | --- |
| [`CapacityLimitSpec.scala:29`][capacity-spec] | W2, #1390 | Listener, incoming, outgoing, and a second listener consume 4 slots. Extra `Bind` and `Connect` return the original message payload. Separately verify that closing a slot allows the next request to succeed |
| [`InetSocketOptionSpec.scala:33`][inet-spec] | W4, W5 | Set `ReusePort(true)` before listener bind. Verify the socket option on supported OSes and a typed error on unsupported OSes |
| [`InetSocketOptionSpec.scala:46`][inet-spec] | W4, W5 | Set `ReusePort(true)` before outgoing connect and observe at the same phase and socket |
| [`InetSocketOptionSpec.scala:59`][inet-spec] | #1757 | Pre-bind option on UDP. Verified on the UDP side using shared `InetSocketOption` |
| [`InetSocketOptionSpec.scala:72`][inet-spec] | W1, #1757 | Replace Java factory and value equality with shared Rust Inet option values across TCP and UDP. Counting this single case (which includes UDP) waits until both sides have evidence |
| [`ByteBufferCleanerSpec.scala:28`][cleaner-spec] | W1 | Direct buffer release via JVM reflection. Rust tests eviction at the reuse cap and lease reclamation on shutdown. **Owner decision required:** `do_not_port` status for the upstream case is undecided (evidence: `ByteBufferCleanerSpec.scala:28-32`, `ByteBufferCleaner.java:48-67`; recommendation: mark `do_not_port` as JVM-specific reflection and cover memory reclamation via W1 RAII drop tests) |

### TcpConnectionSpec

In declaration order from [`TcpConnectionSpec.scala:97-917`][connection-spec].

| Line | Wave | Observation reproduced in Rust |
| --- | --- | --- |
| 102 | W2 | Apply `ReuseAddress` before connect |
| 110 | W2 | Upstream is `ignore`. Independently of initial values, apply `KeepAlive(false)` only after connect and verify `Connected` follows |
| 123 | W2 | Registered handler receives consecutive data in order |
| 137 | W2 | When data remains, one read notification delivers buffer-sized data plus the remaining chunk (2 messages) |
| 159 | W2 | Data arriving immediately after connect is delivered after `Register`, and read can be re-armed |
| 180 | W2 | ACK goes to the writer; writes without tokens still deliver bytes to the peer |
| 206 | W2 | Send a large buffer in chunks and verify every byte at the peer |
| 228 | W2 | `NoAck` write produces no reply |
| 236 | W2 | Empty write with ACK immediately replies ACK |
| 244 | W2 | Empty write with `NoAck` and token-carrying `NoAck` both produce no reply |
| 254 | W6 | Use a temporary file instead of Jimfs and verify the exact byte range and ACK at the peer |
| 278 | W2 | Verify compound data order and receive ACKs 1, 3, and 4 in order including empty elements |
| 313 | W2 | Upstream is unconditionally `pending`. Force short writes and `WouldBlock` via test Port to verify rejection of follow-up and empty writes plus the first ACK |
| 363 | W3 | Deliver a late readable notification after suspend with 0 reads; receive pending data after resume |
| 387 | W3 | In pull mode with no retained read interest, emit 1 read per `ResumeReading`; check full/short reads and subsequent data arrival |
| 427 | W2 | Drain pending write for ACK, deliver `Closed` to handler and requester, stop actor, peer sees EOF |
| 454 | W2 | Deliver `Closed` only once when handler and close requester are the same actor |
| 463 | W2, W4, W5 | `Abort` emits `Aborted` and stops; peer observes RST distinct from EOF |
| 492 | W3 | Drain pending write, send FIN, wait for peer close, then emit `ConfirmedClosed` |
| 523 | W3 | Upstream is `pending` on Windows. Use a controlled Port to verify ACK before FIN and no completion before peer EOF |
| 558 | W2 | Peer EOF emits `PeerClosed` and stops |
| 569 | W3 | Writes and ACKs continue after peer EOF, and normal `Close` emits `Closed` |
| 587 | W3 | Writes and ACKs continue after peer EOF, and `ConfirmedClose` completes without waiting |
| 605 | W2, W4, W5 | Peer abort emits `ErrorClosed` once; match typed reset cause instead of OS-specific message strings |
| 619 | W2 | Writing after peer reset delivers `ErrorClosed` to both handler and writer |
| 635 | W2, W4, W5 | Refused connection returns the original `Connect` and stops |
| 657 | W2, #1758 | Return failure from the name-resolution injection point and check original `Connect` and cause; real DNS wiring is tracked in #1758 |
| 667 | W2 | Time out an unestablished connection with virtual time |
| 679 | W2 | Receive `Connected`, omit `Register`, and verify actor stops |
| 692 | W2 | Stop the watched actor before connect completes and verify child stops and reclaims resources |
| 703 | W2 | Repeat incomplete `finish_connect` and fail after initial attempt plus configured retries; separately test connection refusal allowed by upstream |
| 745 | W2 | Stopping the registered handler stops the connection |
| 757 | W2 | Send `ResumeWriting` while full and wait for `WritingResumed` until drain completes |
| 795 | W2 | Suspension remains after draining and resumes immediately on `ResumeWriting` |
| 831 | W2 | With `useResumeWriting = false`, reject while full and accept without a resume command once empty |
| 864 | W2 | With the same setting, deliver subsequent ACK once drained |
| 890 | W2, W4, W5 | Stop the actor before `Register` and verify peer observes RST. Replace upstream Windows `OP_CONNECT` and environment-dependent `pending` with Port ordering checks and local OS tests |

### TcpIntegrationSpec

In declaration order from [`TcpIntegrationSpec.scala:42-227`][integration-spec]. Normal cases run over real loopback in W4 and W5. Cases requiring controlled wait or error ordering also have W2 actor tests.

| Line | Observation reproduced in Rust |
| --- | --- |
| 44 | Bind returns `Bound` with the actual local port |
| 46 | Register both sides; client gets `Closed`, server gets `PeerClosed`, both stop |
| 55 | Client aborts; local `Aborted`, peer `ErrorClosed`, both stop |
| 64 | Same client abort after bidirectional traffic |
| 75 | Server aborts; local `Aborted`, peer `ErrorClosed`, both stop |
| 84 | Same server abort after bidirectional traffic |
| 95 | `PoisonPill` to client; peer gets `ErrorClosed`, both stop |
| 104 | `PoisonPill` to client after bidirectional traffic |
| 115 | `PoisonPill` to server; peer gets `ErrorClosed`, both stop |
| 124 | `PoisonPill` to server after bidirectional traffic |
| 135 | Request/response bytes, each ACK, `Closed`, and `PeerClosed` |
| 157 | Large send and ACK with small socket buffers; also reproduce backpressure deterministically via Port |
| 178 | No `Connected` while connect does not respond; replace TEST-NET traffic with an incomplete response from test Port |
| 188 | Fail a pre-connect option and verify cause, original command, and single socket cleanup |
| 210 | Stop connection actor before registration and verify peer EOF or error, DeathWatch, and cleanup |

### TcpListenerSpec

In declaration order from [`TcpListenerSpec.scala:38-129`][listener-spec].

| Line | Wave | Observation reproduced in Rust |
| --- | --- | --- |
| 38 | W2 | Register listener with selector |
| 40 | W2 | After registration, bind requester receives `Bound` with listener as sender |
| 49 | W2 | Pass accepted socket to parent and spawn incoming worker |
| 69 | W2 | Push mode keeps accepting after one accept |
| 85 | W3 | Pull mode notifies no further connections until next `ResumeAccepting` |
| 119 | W2 | `Unbind` replies `Unbound` after OS close completes and stops listener |
| 129 | W2 | Close accepted socket if selector transfer is rejected |

### Owner decisions and escalation items

The items below are intentionally left open at design time for decision before starting implementation or the relevant wave. Track #1757 and #1758 work as dependencies, and update the case ledger and divergences when each implementation PR passes its tests. [`ByteBufferCleaner.java:48-67`][cleaner], [Testing and ledger accounting rules][testing-guide]

**Owner decisions required**

- **`do_not_port` status for `ByteBufferCleanerSpec`.** How to classify the test that frees direct buffers via JVM reflection `invokeCleaner` (evidence: `ByteBufferCleanerSpec.scala:28-32`, `ByteBufferCleaner.java:48-67`; recommendation: mark `do_not_port` as JVM-specific and cover memory reclamation via W1 `BufferPool` and `BufferLease` RAII drop tests).
- **`excluded` determination for upstream cases that cannot match verbatim.** Accounting for Java factories, OS-specific `pending` cases, effective `SO_SNDBUF` values, and Windows JDK-specific detection settings that do not match identically even in contract tests (evidence: `InetSocketOptionSpec.scala:33-81`, `TcpConnectionSpec.scala:110,313,523,890`, `Tcp.scala:640-644`; recommendation: count only cases verified by contract tests and request per-case approval with replacement test `file:line` for irreproducible cases).
- **W6 `WritePath` ranges, path representation, platform differences, and exclusion candidates.** Finalizing UTF-8 path representation, range boundaries, platform differences, and exclusion candidates (evidence: `Tcp.scala:374-387`, `TcpConnection.scala:201-206,506-547`, `TcpConnectionSpec.scala:254`; recommendation: obtain approval on these points before starting W6 and count only verified cases in the ledger).

**Escalation items (areas where Pekko compatibility gaps may remain)**

- **Handling zero-valued size settings.** Avoiding zero progress and empty-buffer reads when `0` is passed to `direct-buffer-size`, `max-received-message-size`, or `file-io-transferTo-limit` (evidence: `Tcp.scala:619,625-634,646-651`).
- **Slot release timing immediately after child termination.** Handling any remaining synchronization gap between observing `Terminated` and physical socket deregistration on immediate re-allocation (evidence: `SelectionHandler.scala:327-337,367-384`).
- **Early EOF and `WritingResumed` in `WritePath`.** Differences between upstream `FileChannel.transferTo` retry via `UpdatePendingWriteAndThen` and early-EOF termination or completion notification (evidence: `TcpConnection.scala:201-206,534-547`).

## Phased implementation

Per the design decision (owner-approved, 2026-12-11), start of this plan is scheduled **after `stream`, `remote`, and `Serialization` (#1759)**, keeping ledger entries `unported`. Each PR ships verifiable behavior together with its required proofs and replays. For every upstream case ported, confirm RED for the expected reason before implementing. Shared exit criteria: `bash scripts/check_pr.sh`, `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`, `python3 scripts/check_crate_dependencies.py`, and required public API diff checks. Test file names and Lean target names below are planned names to be created during implementation. Reviews of PRs with execution paths check each wave's observations against upstream cases. Each wave builds on the verified contract of the previous PR.

### W1 Shared infrastructure and resource lifetimes

- [ ] Scheduled after `stream`, `remote`, and `Serialization` (#1759); code dependency is current `main`. Covers Port IO contracts, kernel `IoExtension`, selector registration, buffer pool, kernel-domain capacity and allocation, and verification registrations. Exercise existing `ExtensionId` and `/system` spawning with a test actor. Public surface at this wave is generic extension lookup and Port contracts.
- [ ] Connect a test Port to production `SelectionHandler` and `BufferPool` and drive register -> ready -> disarm -> slot reuse. Cover pool limits 0 and 2, allocation failure, and release when full. Observe 1 notification per armed interest, at most 2 cached buffers, and 0 registrations after stop.
- [ ] `cargo test -p fraktor-actor --test io_extension_test`, `cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib io_selection_mbt_test`, `cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib io_buffer_pool_mbt_test`, `bash tools/lean/scripts/build.sh lake build IoSelection IoBufferPool`.

### W2 TCP connection setup and push data transfer

- [ ] After W1. Covers kernel manager, listener, incoming, outgoing, shared connection, public TCP commands, setup and write decisions, and corresponding specs and MBT. Startup uses an explicitly injected transport.
- [ ] Drive bind, connect, accept, register, bidirectional Write and ACK, close, abort, and unbind on real actors through the `IO(Tcp)` equivalent with a test Port. Verify 4 slots succeed and the next bind and connect return the original command. Under congestion, hold at most 1 pending write. Verify outputs byte for byte.
- [ ] `cargo test -p fraktor-actor --test capacity_limit_spec --test tcp_push_mode_test --test tcp_connection_mbt_test`, `bash tools/lean/scripts/build.sh check TcpConnection`.
- As built: `CapacityLimitSpec` is `green`. `TcpListenerSpec` is `green` since W3. `TcpConnectionSpec` stays `unported`, because it also covers half-close. `Connect` takes a numeric `SocketAddr` only; hostnames follow with the DNS resolver. An accepted socket travels to its connection actor in a one-shot handle, and an unused handle closes the socket.

### W3 Pull Mode and half-close

- [x] After W2. Pull mode on existing listener and connection, read suspend, related domain logic, specs, and MBT. Drive `AcceptCredit` and `ReadGate` through public actor commands.
- [ ] Half-close: `ConfirmedClose`, `keepOpenOnPeerClosed`, and `HalfClose` through public actor commands. It comes with `TcpConnectionSpec`, whose cases need it.
- As built: `TcpListenerSpec` and `TcpIntegrationSpec` are `green` on the network in memory of the tests. Both sides of an integration case run in one actor system. The same cases run over loopback with the adaptors of W4 and W5.
- [ ] Send identical byte streams in push and pull modes. In pull mode, verify at most 1 `Received` per `ResumeReading` or processed `Ready(Read)`, and confirm with a test Port that when the first `ResumeReading` hits `WouldBlock` and the second reads data, the next data arrives without another `ResumeReading` (upstream order). Confirm 0 accept calls on a listener with 0 credit. Swap which side sends FIN first and confirm 0 `ConfirmedClosed` notices before peer EOF after draining.
- [ ] `cargo test -p fraktor-actor --test tcp_connection_spec --test tcp_listener_spec --test tcp_integration_spec --test tcp_pull_mode_mbt_test --test tcp_half_close_mbt_test`, `bash tools/lean/scripts/build.sh lake build TcpConnection TcpHalfClose`.

### W4 std host implementation

- [ ] After W3. Covers std networking implementation, host dependencies and wiring, and loopback specs and MBT. Review dependency tree and proof of non-blocking connect, pre-bind options, backlog, read/write, and cancellation.
- [ ] Exercise bind, connect, send/receive, half-close shutdown, RST, and re-bind to the same address after unbind over OS loopback with the std adaptor. Confirm 0 I/O syscalls and 0 repeated notifications on an idle connection with 0 read/write requests, and 0 live FDs after selector shutdown.
- [ ] `cargo test -p fraktor-actor-adaptor-std --test std_tcp_selector_mbt_test`, `cargo test -p fraktor-actor --test tcp_integration_spec --test inet_socket_option_spec`, `cargo tree -p fraktor-actor-adaptor-std -e normal,features`. Verify paths and OS-supported options on Linux, macOS, and Windows.

### W5 Tokio host implementation

- [ ] After W3. Extract any parts shared with W4 into Port test contracts. Covers Tokio networking implementation and `net` feature, host wiring, and Tokio loopback specs and MBT.
- [ ] Apply the same socket contract on a real Tokio runtime. Stop tasks both while waiting on connect/accept/read/write and before first poll, leaving 0 tasks and 0 registrations after runtime shutdown. Keep at most 1 wait per direction per connection. Right after a real `WouldBlock` clears readiness, have the peer send data and FIN and finish the bypass read short (both a single pull read and a short push read); confirm on Linux, macOS, and Windows that remaining bytes and EOF arrive on the next wait notification without timing out. Verify the negative control without FIN: because Tokio keeps `READ_CLOSED` even after clearing readiness (tokio 1.54.1 `src/runtime/io/scheduled_io.rs:372-377`), a mutant that clears readiness after a positive read still passes when FIN is sent. When the peer sends only data with remaining bytes, a mutant that clears readiness after a positive read fails by timing out at the first diverging step (the next wait after the short read) without delivering remaining bytes.
- [ ] `cargo test -p fraktor-actor-adaptor-tokio --test tokio_tcp_bridge_mbt_test`, `cargo test -p fraktor-actor --features tokio --test tokio_tcp_integration_spec --test tokio_inet_socket_option_spec`, `cargo tree -p fraktor-actor-adaptor-tokio -e normal,features`. Check shutdown ordering and reentrancy on multi-threaded runtimes as well.

### W6 WritePath and compatibility verification

- [ ] Shared range and progress logic can start from W3; end-to-end real-file verification on both adaptors follows W4 and W5. Covers `FileTransferChannel` implementation, pure file-phase decisions, file handling in both adaptors, and specs and MBT.
- [ ] Send a non-zero-offset range from a temporary file and verify peer bytes, ACKs, and mixed compound ordering. Reproduce early EOF, open failure, missing capability, and the abort vs file-completion race. Keep at most 1 unsent file chunk and emit 0 ACKs after abort.
- [ ] `cargo test -p fraktor-actor --features tokio --test tcp_write_path_spec --test tcp_write_path_mbt_test`, `bash tools/lean/scripts/build.sh lake build TcpWritePath`. Count only verified cases after approval of ranges, string paths, file completion notices, platform differences, and exclusion candidates under [Owner decisions and escalation items](#owner-decisions-and-escalation-items).

Wait performance checks use W1-W3 operation counts as the baseline. In W4 and W5, record initial wait counts and CPU usage under identical OS and loopback conditions for 1 connection and then multiple idle and active connections. Reject continuous notifications, O(N) idle scans, and post-close leaked resources in W4 and W5 checks. In W6, send a large file to a slow peer and measure chunk caps and isolation onto the blocking executor. Initial measurements belong to the implementation PRs; this document makes no performance promises.

Prepare each wave's replay according to its `mode` in `mbt-replays/`. For fixture-based specs (`mode: fixture`), add `scripts/quint_fixtures/<fixture-name>.py` defining `FIXTURE` (`spec`, `out`, `runs`, `fields`, and negative-control `mutants`), generate `*_traces.json` with `python3 scripts/quint_run_fixtures.py <fixture-name>`, and confirm zero diff with `python3 scripts/quint_run_fixtures.py --check <fixture-name>` (unknown names exit 2 with `unknown fixture(s)`). Record the generated `fixture` and `generator: scripts/quint_run_fixtures.py` in the registry entry. Specs replayed via `tools/kernel-source-tests` source tests (like the two W1 specs) use `mode: quint-connect` like existing source tests, invoking the quint-connect runner from the registered test without creating a fixture module or adding them to `quint_run_fixtures.py`. Both modes must pass `python3 scripts/check_mbt_gate.py --trace-rules` (trace loading and negative controls, #2306). Because full-registry `python3 scripts/check_mbt_gate.py` fails on pre-existing violations until #2175 finishes, verify in its output that newly added entries have zero violations. Also confirm Quint Verify, Lean Verify, and `MBT replays are selected` in `check_pr.sh`. Review new dependencies, socket and runtime lifetime management, and public API additions in their respective waves.

[issue]: https://github.com/fraktor-io/fraktor-rs/issues/1756
[io]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/IO.scala#L24-L36
[inet]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Inet.scala#L37-L170
[selection]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala
[selection-ready]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L161-L197
[selection-register]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L202-L279
[selection-capacity]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L313-L386
[defaults]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L982-L1077
[pool]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala#L38-L82
[cleaner]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/java/org/apache/pekko/io/ByteBufferCleaner.java#L48-L67
[tcp-settings]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L608-L668
[tcp-options]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L67-L103
[commands]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L133-L187
[tcp-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L256-L412
[tcp-manager]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpManager.scala#L57-L69
[tcp-incoming]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpIncomingConnection.scala#L30-L45
[tcp-outgoing]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala#L52-L152
[tcp-outgoing-resolve]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala#L74-L108
[listener-bind]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpListener.scala#L59-L133
[listener-accept]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpListener.scala#L104-L152
[complete-connect]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L220-L246
[connection]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala
[connection-register]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L74-L107
[connection-read]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L249-L306
[connection-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L159-L206
[connection-buffer-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L439-L504
[connection-close]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L292-L437
[connection-file]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L506-L547
[capacity-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala#L29-L48
[inet-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala#L33-L81
[cleaner-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/ByteBufferCleanerSpec.scala#L28-L32
[connection-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala#L97-L917
[integration-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala#L42-L227
[listener-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala#L38-L144
[system-actor]: ../../crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs#L103
[watch]: ../../crates/actor/kernel/src/kernel/actor/actor_context.rs#L721
[receive-timeout]: ../../crates/actor/kernel/src/kernel/actor/actor_context.rs#L875
[scheduler]: ../../crates/actor/kernel/src/kernel/actor/scheduler.rs#L112
[tell]: ../../crates/actor/kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs#L489
[weak-actor]: ../../crates/actor/kernel/src/kernel/actor/actor_ref/weak_actor_ref.rs#L48
[lock-cell]: ../../crates/actor/kernel/src/kernel/sync/lock_cell.rs#L60
[message]: ../../crates/actor/kernel/src/kernel/message.rs#L163-L175
[message-identity]: ../../crates/actor/kernel/src/kernel/message.rs#L274-L275
[bytes]: ../../crates/actor/kernel/src/kernel/bytes/byte_string.rs#L183
[bytes-copy]: ../../crates/actor/kernel/src/kernel/bytes/byte_string.rs#L781
[dns-settings]: ../../crates/actor/kernel/src/kernel/io/dns/settings/dns_settings_config.rs#L49
[dispatchers]: ../../crates/actor/kernel/src/kernel/dispatch/dispatchers.rs#L33-L43
[domain-lib]: ../../crates/actor/domain/src/lib.rs#L17-L26
[kernel-manifest]: ../../crates/actor/kernel/Cargo.toml#L26-L37
[domain-manifest]: ../../crates/actor/domain/Cargo.toml#L9-L13
[std-manifest]: ../../crates/actor/adaptor-std/Cargo.toml#L12-L28
[tokio-manifest]: ../../crates/actor/adaptor-tokio/Cargo.toml#L12-L21
[std-boundary]: ../../crates/actor/adaptor-std/src/channel_boundary.rs#L109
[tokio-boundary]: ../../crates/actor/adaptor-tokio/src/tokio_channel.rs#L111
[tokio-spawner]: ../../crates/actor/adaptor-tokio/src/tokio_spawner.rs#L30-L47
[lean-guide]: ../guides/lean-aeneas.md
[testing-guide]: ../guides/testing-and-verification.md
[mbt-guide]: mbt-definition-and-gate.md
[mbt-example]: ../../mbt-replays/dispatcher-inheritance.json
[full-check]: ../../scripts/check_pr.sh#L59-L151
[ledger-cleaner]: ../../ledger/nodes.yaml#L2004
[ledger-capacity]: ../../ledger/nodes.yaml#L2315
[ledger-inet]: ../../ledger/nodes.yaml#L3953
[ledger-tcp]: ../../ledger/nodes.yaml#L6198-L6297
[socket2]: https://docs.rs/socket2/0.6.5/socket2/struct.Socket.html
[polling]: https://docs.rs/polling/3.11.0/polling/struct.Poller.html#method.add
[tokio-socket]: https://docs.rs/tokio/1.54.1/tokio/net/struct.TcpSocket.html#method.from_std_stream
[tokio-stream]: https://docs.rs/tokio/1.54.1/tokio/net/struct.TcpStream.html#method.ready
[tokio-try-io]: https://docs.rs/tokio/1.54.1/tokio/net/struct.TcpStream.html#method.try_io
