# Pekko v2.0.0-Compatible DNS Implementation Plan

English | [日本語](./io-dns-port-plan.ja.md)

[Issue #1758][issue-dns] covers resolving A, AAAA, and SRV records through `IO(Dns)` and caching the results. This plan connects Pekko's asynchronous resolver to the existing DNS configuration and wire-format modules. Caching and resolution-order decisions live in the `no_std` domain crate, and actor and socket execution paths are wired in subsequent waves.

Start timing and phase ordering follow the design decision (owner-approved, 2026-12-11). Classic `IO(Tcp)` and `IO(Udp)` remain non-deprecated official APIs in Pekko v2.0.0, so they are not marked `do_not_port`. They stay `unported` in the ledger and are scheduled **after `stream`, `remote`, and `Serialization` (#1759)**. In this plan, Wave 3 (which uses TCP, [#1756][issue-tcp]), Wave 4 (which uses UDP, [#1757][issue-udp]), and Wave 6 (which integrates and exposes both adaptors) proceed after `stream`, `remote`, and `Serialization` (#1759), following #1756 and #1757. Wave 1 (cache), Wave 2 (resolver), and Wave 5 (default ID generator) do not depend on IO implementations and can be verified independently ahead of time, while overall completion of #1758 follows #1756 and #1757. Acceptance criteria for each PR are listed in [Phased PRs](#phased-prs).

The upstream reference is Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`). Upstream Scala paths are relative to [core `org/apache/pekko/io`][pekko-io] and [the matching `actor-tests` directory][pekko-specs], and fraktor paths are relative to the repository root. The current code baseline is `141bb06048e6570f5e6be733734b5283e1313f60`.

## Existing DNS foundation

| Location and current code | Responsibilities reused as-is | Parts implemented in follow-up waves |
|---|---|---|
| `crates/actor/port/src/dns/host_dns_configuration.rs:43-54`, `resolv_conf/parser.rs:38-104`, `nameserver_address_parser.rs:66-73` | `HostDnsConfiguration` (`name_servers`, `resolv_conf`), `ResolvConf`, numeric address and port parsing | Reuse the TCP and UDP ports from #1756 and #1757. Zero new DNS-specific socket ports are added. |
| `crates/actor/port/src/time.rs:31-34`, `id/id_generator.rs:32-35`, `id/id_generator_policy.rs:31-45` | `Clock::monotonic`, `IdGenerator::next_id`, 3 ID policies | Convert between signed `i16` and wire `u16` as the same 16 bits at the boundary. The resolver owns ID reservation and release. |
| `crates/actor/kernel/src/kernel/io/dns/dns_settings_values.rs:51-104`, `dns_settings_config.rs:49-77`, `cache_policy.rs:19-33`, `ttl.rs:27-53` | Keep the fieldless `DnsSettings` for address parsing. Use `DnsSettingsValues` to resolve typed settings and host info, and use `CachePolicy` and `Ttl` as configuration values. | Hold extension dispatcher, provider selection, cleanup interval, and deployment config in `DnsExt` settings. Place TTL ordering and expiration logic in the domain crate. |
| `crates/actor/kernel/src/kernel/io/dns/message.rs:31-99`, `message_flags.rs:40-89`, `question.rs:30-65`, `domain_name.rs:46-123`, `resource_record.rs:32-105` | `Message::parse`, TC flag, name compression reading, `RecordType` and `RecordClass` with numeric codes, TTL, raw RDATA bytes | Add query encoding, question matching, response code classification, and typed RDATA for A, AAAA, CNAME, and SRV. Preserve existing public methods and tests on raw `Message` and `ResourceRecord`. |
| `crates/actor/adaptor-std/src/dns/system_host_dns_configuration.rs:79-159`, `id/random_id_generator.rs:63-98`, `time.rs:30-51`, `scheduler.rs:41-61` | `/etc/resolv.conf` and Windows IP Helper, `SystemClock`, `RevolverSchedulerDriver`, `ThreadLocalRandom`, and `SecureRandom` | `EnhancedDoubleHashRandom` came with Wave 5. This policy is the default for Pekko `async-dns`. [Upstream `reference.conf:1276-1282`][config-id] |
| `crates/actor/adaptor-tokio/src/time.rs:39-57`, `scheduler.rs:46-96`, `Cargo.toml:12-14` | `TokioClock` and `TokioTickDriver`. Reuse the TCP and UDP adaptors from #1756 and #1757. | Combine with the std host configuration and ID generator during composition. Zero DNS-specific code is added here. |

## Crate layout and public contract

Dependencies follow `kernel -> kernel-domain`, `kernel -> port`, `adaptor-std -> port`, and `adaptor-tokio -> port`. Composition happens in the existing runtime assembly layer of `fraktor-actor`, passing connected ports and typed settings into the kernel. `kernel-domain` has zero crate dependencies and remains `no_std` alongside `port` and `kernel`. Shared references inside the kernel use `kernel::sync::{Arc, Weak}`. See `crates/actor/kernel/Cargo.toml:28-30`, `crates/actor/domain/src/lib.rs:17-26`, both adaptor manifests (`Cargo.toml:12-15`), and [Rust Coding Rules](../guides/coding-rules.md).

| Crate | Planned layout | Upstream reference and responsibility |
|---|---|---|
| `fraktor-actor-port` | `src/dns/`, `src/time.rs`, `src/id/`, IO ports from #1756 and #1757 | Existing host config, monotonic clock, ID supply, and TCP/UDP contracts implemented by socket adaptors. |
| `fraktor-actor-domain` | `src/dns/cache.rs`, `resolution.rs`, `exchange.rs`, `request_ids.rs`, `tcp_frame.rs`, and responsibility submodules | `SimpleDnsCache.Cache` and expiration checks, `CachePolicyIsOrdered`, candidate names and failover, response and TC acceptance, ID reservation state, and TCP frame boundaries. Types and transitions are detailed below. |
| `fraktor-actor-kernel` | `Dns` in `src/kernel/io/dns.rs`, `dns/protocol.rs` and `protocol/`, `dns/records.rs` and `records/`, `dns/extension.rs` and `extension/` | `Dns`, `DnsExt`, extension `Settings`, `DnsProtocol.Resolve`, `Resolved`, `RequestType`, `IpVersionSelector`, typed records, and address selection. [Upstream `Dns.scala:36-179`][dns-api] [Upstream `dns/DnsProtocol.scala:39-126`][dns-protocol] |
| `fraktor-actor-kernel` | `SimpleDnsCache` and `PeriodicCacheCleanup` in `src/kernel/io/dns/cache/`, `DnsProvider` and `AsyncDnsProvider` in `dns/provider/`, `SimpleDnsDispatch` and `AsyncDnsDispatch` in `dns/dispatch/` | Routing, periodic cleanup, and `GetCache` for `SimpleDnsManager` and `AsyncDnsManager`. Typed providers construct the cache and `Props`. [Upstream `SimpleDnsManager.scala:25-63`][simple-manager] [Upstream `DnsProvider.scala:26-45`][provider] [Upstream `dns/internal/AsyncDnsProvider.scala:27-30`][async-provider] [Upstream `dns/internal/AsyncDnsManager.scala:39-109`][async-manager] |
| `fraktor-actor-kernel` | `AsyncDnsResolver`, `DnsResolutionActor`, `ResolutionAnswer`, `RequestIdInjector`, and `TcpDnsClient` in `src/kernel/io/dns/resolver/`, `DnsClient` and private query/response messages in `dns/client/` | Coalescing waiters for the same key, per-query progress, UDP binding and TCP fallback, and cleanup on stop or restart. [Upstream `dns/internal/AsyncDnsResolver.scala:90-150,183-458`][resolver] [Upstream `dns/internal/DnsClient.scala:35-55,61-260`][udp-client] [Upstream `dns/internal/TcpDnsClient.scala:29-117`][tcp-client] |
| `fraktor-actor-adaptor-std` | `src/dns/`, `src/id/random_id_generator.rs`, `src/id/enhanced_double_hash_generator.rs` | Bundles OS configuration, OS-sourced randomness and seeding, and std IO. Adds only the default ID generator while keeping the existing 2 policies and `IdGenerator` contract intact. [Upstream `dns/IdGenerator.scala:55-93`][id-generator] |
| `fraktor-actor-adaptor-tokio` | Existing `src/time.rs`, `src/scheduler.rs`, and IO modules from #1756 and #1757 | Supplies Tokio time, waiting, and sockets. The composition layer passes std DNS configuration and the ID generator. |

Every new type goes in its own file, with zero added re-exports. Define public types directly in modules that own meaningful children. For example, define `Resolve` in `protocol.rs`, `Resolved` and its address-selection child module in `protocol/resolved.rs`, and `RequestType` with its query-kind child module in `protocol/request_type.rs`. Declare leaf modules for internal types with private `mod` and place callers in the parent or its children. Name the types corresponding to upstream `Manager` with the `Dispatch` suffix to satisfy `ambiguous-suffix`. During implementation, verify existing DNS type paths and APIs with `syn checker` and `scripts/pub_api_diff.py`. [Module wiring rules](../../tools/syn-check/notes/module-wiring.md)

### Extension startup and responses

- `Dns` implements `ExtensionId` and creates one `DnsExt` per `ActorSystem` via `register_extension`. The manager obtained from the shared `IO` infrastructure is the local system actor `IO-DNS`. `DnsExt` creates a single cache shared by reference between the manager and its routees. Host configuration is resolved into `DnsSettingsValues` at composition time so `HostDnsConfiguration` itself is never placed into actor `Props`. Internal `load_async_dns(name)` keeps one instance per name on each extension with independent settings and cache. Name reservation and creation are serialized through the mutable reference during `ActorSystem` registration. [Upstream `Dns.scala:80-165`][dns-api] [Upstream `IO.scala:24-36`][io-apply] [fraktor `actor_system_extensions.rs:66-116`](../../crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs#L66-L116)
- `cached(&Resolve)` returns `Option<Resolved>` immediately. `resolve` returns the cached value on a hit, or dispatches `Resolve` with the sender and returns `None` on a miss. Sending `Resolve` directly to the actor replies to the sender even on a cache hit. A successful `Resolved` holds the resolved name, answer records, and additional records. Recoverable failures carry a typed error inside the existing actor `Status` failure. `Resolve` defaults to both IPv4 and IPv6. Address selection prefers the first IPv4 address, and typed settings allow reversing that preference. If no matching address exists, `address` returns a typed error. [Upstream `Dns.scala:36-67,173-183`][dns-api] [Upstream `dns/DnsProtocol.scala:41-71,88-126`][dns-protocol]
- `SimpleDnsDispatch` spawns the provider's `Props` with `FromConfig` and forwards `Resolve` while preserving the sender. `AsyncDnsDispatch` answers `GetCache` with the same cache reference held by the extension. For cleanable caches, schedule periodic sweeps with `TimerScheduler::start_timer_with_fixed_delay` so the first sweep also runs after the configured interval. Stop and restart invalidate the timer generation. Because `FromConfig` requires deployment config, register a default round-robin router with 1 routee and an unbounded mailbox under `IO-DNS/async-dns`. Use `INTERNAL_DISPATCHER_ID` from #1511 as the dispatcher. [Upstream `reference.conf:350-367`][config-router] [Upstream `SimpleDnsManager.scala:32-63`][simple-manager] [Upstream `dns/internal/AsyncDnsManager.scala:75-109`][async-manager] [fraktor `from_config.rs:23-32`](../../crates/actor/kernel/src/kernel/routing/router_config/from_config.rs#L23-L32) [fraktor `dispatchers.rs:38`](../../crates/actor/kernel/src/kernel/dispatch/dispatchers.rs#L38)

### Defaults and Pekko compatibility (escalation point)

Pekko's default resolver is `inet-address` (`reference.conf:1202`). Rejecting the default `inet-address` resolver as unsupported is ruled out because it changes Pekko's default behavior. This plan assumes a compatible path (`InetAddressDnsProvider` and `InetAddressDnsResolver` equivalents) so calling `IO(Dns)` with default settings resolves names, while `SimpleDnsDispatch` implements the forwarding and cleanup contract and is verified with a controlled provider. Where `no_std` environments or other setups lacking host synchronous name resolution cannot preserve `inet-address` compatibility, treat the gap as an escalation item rather than a design option (evidence: `reference.conf:1192-1225`, `InetAddressDnsResolver.scala:110-122`). [Upstream `reference.conf:1192-1225`][config-provider] [Upstream `InetAddressDnsResolver.scala:110-122`][inet-resolver] [Porting Rules §2](../guides/porting-and-design.md)

Inside `async-dns`, defaults are: positive TTL `forever` (use the minimum answer TTL without an upper cap), negative TTL `never`, `nameservers`, `search-domains`, and `ndots` set to `default`, query timeout `5s`, cleanup interval `120s`, and ID policy `enhanced-double-hash-random`. If nameservers cannot be read from the host, return the existing `DnsSettingsValues::new` error. Embedded targets and deterministic tests inject numeric addresses, a test clock, and a test ID generator. [Upstream `reference.conf:1224-1282`][config-async] [Upstream `dns/DnsSettings.scala:61-85,109-166`][dns-settings]

## Pure decisions and actor state

The kernel passes timestamps, received byte slices, and candidate IDs as plain values to the domain crate, then executes socket operations, timers, and replies based on the returned decisions. No `ActorRef`, port trait object, or lock enters `kernel-domain`. Domain logic does not depend on the existing public `CachePolicy`, `Ttl`, or IO message types and accepts only the values needed for decisions.

### Cache

- The cache key is the pair of original name and `RequestType`. `Resolved.name` can hold the candidate name that succeeded. When answers are non-empty, use `min(positive policy, all answer TTLs)`. Ordering is `Never < Ttl(shorter first) < Forever`. A wire TTL of 0 maps to `Never`. Additional record TTLs do not participate in the comparison. Store an empty successful response when the negative policy is not `Never`. Errors returned on timeout or all-server failure write zero entries to the cache. [Upstream `dns/internal/package.scala:35-47`][cache-order] [Upstream `dns/internal/AsyncDnsResolver.scala:135-150`][resolver-cache] [Upstream `dns/CachePolicy.scala:45-70`][cache-policy]
- `CacheLifetime` provides the ordering across `Never`, finite, and infinite lifetimes, along with deadline computation and liveness checks. The clock is anchored at cache construction time, and both elapsed time and finite TTLs are truncated to milliseconds. Finite deadlines add in a wide integer type and hit only when `now < deadline`. A finite TTL under 1 ms expires at the current timestamp. Overwriting the same key with `Never` removes hits on the previous value as well. [Upstream `SimpleDnsCache.scala:45-55,90-105,122-123`][cache]
- The kernel updates the value map and the expiration index together. As upstream, the index is ordered by the deadline alone and keeps the first key of each deadline, and an overwrite leaves the old index entry in place. Cleanup pops due entries from the front using `CacheDeadline` expiration checks and verifies the current deadline before removal. It does not find a second key with the same deadline, whose value stays until it is overwritten. `cached` returns `None` for it at and after the deadline all the same. The Quint model and its negative controls cover equal deadlines and overwrites. [Upstream `SimpleDnsCache.scala:86-140`][cache-sweep]
- `LockCell::with` wraps only operations on cache values and the expiration index. Call the clock outside the lock, and drop extracted references outside the lock. `get` uses the timestamp captured for that operation. Zero actor waiters or arbitrary callbacks are stored in the cache. [fraktor `lock_cell.rs:118-147`](../../crates/actor/kernel/src/kernel/sync/lock_cell.rs#L118-L147)

### Candidate names and query progression

1. `AsyncDnsResolver` checks the cache and handles shortcuts for numeric IPs and `localhost`. Numeric IPs send zero queries and return a record with upstream's `effectivelyForever` (`i32::MAX` seconds). Malformed numeric strings that match the IPv4 shape fail. `localhost` initializes keys for both-family, IPv4-only, and IPv6-only requests. Because upstream uses `ARecord` even for IPv6-only `localhost`, locally generated A values must represent both IP families. Verify edge cases for zoned IPv6, IPv4-mapped IPv6, leading zeros, and letter casing against upstream. [Upstream `dns/internal/AsyncDnsResolver.scala:57-76,98-119,161-175`][resolver-shortcut]
2. If the same key is already in flight, append the requester to the waiter list. Create a `DnsResolutionActor` only on the first miss. `SearchPlan` lists `name.search-domain` in configured order, placing the original name first when `dot_count >= ndots` and last otherwise. Lowercase each candidate equivalent to `Locale.ROOT`. An empty search list yields only the original name. Handle duplicate candidates and trailing dots in input according to upstream expansion rules. Existing configuration rejects explicit negative `ndots`, while host-derived values come from `DnsSettingsValues::ndots` and are compared as signed integers. [Upstream `dns/internal/AsyncDnsResolver.scala:120-132,349-369`][resolver-search] [fraktor `ndots_setting.rs:59-64`](../../crates/actor/kernel/src/kernel/io/dns/settings/ndots_setting.rs#L59-L64)
3. `ResolutionCursor` owns the current server and candidate indices. An empty successful answer advances to the next candidate on the same server, returning an empty success when candidates are exhausted. Failure or timeout advances to the first candidate on the next server, returning `ResolveFailed` when servers are exhausted. An empty client list returns the same failure. [Upstream `dns/internal/AsyncDnsResolver.scala:125-131,337-369,377-425`][resolver-failover]
4. Each attempt sends selected A and AAAA queries concurrently. When both families are requested, both must succeed, and answers and additionals are concatenated in A then AAAA order. If A fails first, advance to the next server without waiting for AAAA. If AAAA fails first, wait until the A result reaches the join point. `RequestIdInjector` completes cleanup for the other ID. SRV sends a single query and includes returned additional records in the result. An IP request with both flags `false` sends zero queries. [Upstream `dns/internal/AsyncDnsResolver.scala:428-458`][resolver-family]
5. Match results against the original key and resolution generation. On success, update the cache, remove the waiter entry from the table, and reply once to each requester. Remove the waiter entry on failure as well so the same key can be retried. Late responses from an older generation do not remove current waiters. [Upstream `dns/internal/AsyncDnsResolver.scala:135-150,371-375,423-425`][resolver-cache]

### Transaction IDs

`RequestIds` tracks reservations within a single resolver. `RequestIdInjector` calls `IdGenerator` and reserves only an unused ID before sending a query. Generator failure or failing to find a free ID after 65,536 draws in a single allocation fails the request. When the client returns `DuplicateId`, keep the original ID reserved, send the same query with a different ID, and start a new `resolve-timeout`. Release a reservation on a normal response. On timeout, send failure, or unexpected reply, notify the caller of the result, send `DropRequest`, and release the ID only after receiving the matching `Dropped` confirmation. An unconfirmed ID stays reserved for the lifetime of the resolver. [Upstream `dns/internal/AsyncDnsResolver.scala:224-305`][resolver-id]

Correlate reservations and responses with a local generation and question token as well. Stale drop confirmations, timers, or delivered responses do not satisfy the release condition of a newer reservation. Because generations do not travel on the wire, packets with the same source, ID, and question remain identical candidates on the wire. Matching follows the upstream branches below.

### UDP, TCP, and wire format

| State or input | Kernel-observable operations | Evidence |
|---|---|---|
| UDP client startup | Bind local port 0 per nameserver via `IO(Udp)`. Upstream passes `0.0.0.0:0` to an unspecified-family `DatagramChannel.open()` (whether to match the destination IP family for IPv6 nameservers is handled in [Owner decisions and escalation items](#owner-decisions-and-escalation-items) and not decided in this PR). Stash queries until `Bound`, then send them in arrival order. Unbind on stop and stop the TCP child as well. | `dns/internal/DnsClient.scala:61-93,201-211` [Upstream][udp-client], `Inet.scala:102` [Upstream][inet-datagram] |
| Queries, send failures, `DropRequest` | Construct A, AAAA, and SRV questions with class IN. If the ID is already in use, reply `DuplicateId` and keep the original question. Match send failures and drops against the stored question. Drop replies `Dropped` when the question matches or the ID is absent, and keeps the existing request when the ID matches but the question differs. | `dns/internal/DnsClient.scala:100-158,213-241` [Upstream][udp-client] |
| UDP receive | Verify the nameserver IP and port. `ExchangeDecision` returns discard, answer candidate, or TCP fallback based on the active ID and TC bit. Non-TC packets verify the question list length and contents, sorting by name, tolerating trailing dots in comparison, and checking record type and class. | `dns/internal/DnsClient.scala:159-199,223-249` [Upstream][udp-client], `dns/internal/Question.scala:32-40` [Upstream][question] |
| UDP TC=1 with original question | Forward the saved query to a lazily created `TcpDnsClient`. Omit the truncated question section from matching and select by source and ID. Keep the UDP pending entry alive and settle on the first acceptable response, failure, or drop for that query. The original query timer continues running during TCP fallback. | `dns/internal/DnsClient.scala:166-208,251-260` [Upstream][udp-client], `dns/internal/AsyncDnsResolver.scala:273-278` [Upstream][resolver-id] |
| TCP `Idle` and `Connecting` | Issue `Connect` to the same IP and port on the first query. On success, `watch` and `Register`, then unstash queued queries. Queries arriving while connecting wait on the same connection. | `dns/internal/TcpDnsClient.scala:29-57` [Upstream][tcp-client] |
| TCP `Ready` | `Write` a 2-byte big-endian `u16` length prefix followed by the query. The client keeps split headers and bodies, and `FrameStep` finds one complete frame at a time. The client tells itself the trailing bytes of concatenated responses, so a chunk that is already in the mailbox comes first, as in upstream. A TC bit on a TCP response logs a warning and triggers zero recursive fallbacks. | `dns/internal/TcpDnsClient.scala:59-110` [Upstream][tcp-client] |
| TCP close and abnormal termination | `PeerClosed` unwatches the connection and returns to `Idle` for the next query. Connect failure, write failure, or `Terminated` without a close notice fails the client. The parent restarts the child with upstream backoff (min 10 ms, base max 20 s, jitter factor 0.1). If no shared classic backoff helper is available, keep backoff state on the DNS child and compute delays from the existing timer and injected RNG. | `dns/internal/TcpDnsClient.scala:45-48,63-64,83-88` [Upstream][tcp-client], `dns/internal/DnsClient.scala:251-260` [Upstream][udp-client] |

Both UDP and TCP return answer and additional records only on `SUCCESS`. Upstream's defined non-success RCODEs pass as empty successes to the next-candidate check. Unparseable packets and undefined RCODEs produce typed wire errors, and paths where upstream fails the actor are handled through supervision and timeouts. Capture the active token before delayed delivery and verify it right before updating state on reply. Regardless of whether timeout or `Answer` is processed first, each waiter completes at most once. TCP matches frames read from the active connection by ID and checks connection generation on events dequeued after connection close. [Upstream `dns/internal/DnsClient.scala:159-208`][udp-client] [Upstream `dns/internal/TcpDnsClient.scala:59-98`][tcp-client] [Upstream `dns/internal/DnsMessage.scala:38-45,66-68,142-175`][wire]

The encoder sets RD and writes the ID, flags, question count, empty record sections, and questions. Name encoding matches upstream `DomainName.write`, and question encoding matches `Question.write`. The response decoder shares the existing header, question, and record-framing parser and uses the RDATA offset plus the full message buffer to read compressed names in CNAME and SRV records. Raw RDATA bytes alone cannot resolve compression pointers. A and AAAA parse into IP addresses, SRV `priority`, `weight`, and `port` parse as unsigned `u16`, and unknown RRs preserve their type code and raw bytes. Keep typed-parsing rules separate from the published raw parser, and check regressions for TC, existing signed section counts, and TTL 0. [Upstream `dns/internal/DnsMessage.scala:87-103,118-135`][wire-write] [Upstream `dns/internal/DomainName.scala:39-79`][wire-name] [Upstream `dns/DnsResourceRecords.scala:42-118,121-181`][wire-records]

## Verification plan

### One-to-one Quint and MBT mapping

Write Pekko-derived actions and invariants from v2.0.0 implementation and spec lines before writing Rust code. For Rust-specific delivery and drop behavior, document the source in Quint comments and in the implementation PR mapping table. Replay each `.qnt` trace in a single `*_mbt_test.rs` through the real cache, mailbox, timer, and IO actors. Fake `Clock`, ID sequence, and Transport control inputs and outputs. At every step, abstract and compare replies, outgoing sends, deadlines, and reservation state. [Testing and Verification §3, §4.1](../guides/testing-and-verification.md)

The `.qnt` files below live in `crates/actor/bundle/specs/`. MBT path prefixes: `K` is `crates/actor/kernel/src/kernel/io/dns/`, `S` is `crates/actor/adaptor-std/src/id/`, and `A` is `crates/actor/bundle/tests/`. Verify registered test names and paths against actual `cargo test -- --list` output in each implementation PR.

| Quint spec and observed actions | Rust MBT and production path | Initial finite-model bounds | Negative controls and first divergence |
|---|---|---|---|
| `crates/actor/kernel/specs/interface/simple_dns_cache_contract.qnt`. `putAnswer`, `setClock`, `cleanup`. Exact-deadline miss, overwrites, equal-deadline sweeps. | `A/simple_dns_cache_mbt_test.rs`. `SimpleDnsCache::put`, `cached`, `cleanup` with manual clock. | 3 keys, timestamps 0..4, 3 policies. | Changing `get` boundary to `<=` returns `Some` at the deadline. Removing by stale index drops the new value on `sweep`. |
| `dns_resolution_contract.qnt`. `resolve`, `join`, `answer`, `timeout`, `retry_server`, `complete`. Candidate order, empty-success vs failure branches, A/AAAA join. | `crates/actor/bundle/tests/async_dns_resolver_mbt_test.rs`. `AsyncDnsResolver` and `DnsResolutionActor` mailboxes, client queries, timers, replies. | 2 keys, 2 waiters each, 2 servers, 2 extra candidates, A/AAAA/SRV. | Treating empty success as failover sends to the next server after `answer`. Omitting table removal on failure sends zero queries on the next `resolve`. |
| `dns_request_ids_contract.qnt`. `draw`, `reserve`, `duplicate`, `complete`, `request_drop`, `dropped`, `drop_timeout`. Reservation uniqueness and generation matching. | `crates/actor/bundle/tests/support/dns_request_ids_mbt_test.rs`. `RequestIdInjector`, real ask/timeout/drop messages, controlled ID sequence. | 3 IDs, 2 concurrent queries, 3 generations, attempt times 0..4. | Releasing immediately on `duplicate` reuses a colliding ID on the next `reserve`. Releasing on `drop_timeout` reuses an unconfirmed ID. |
| `crates/actor/kernel/specs/interface/tcp_dns_client_contract.qnt`. `query`, `connected`, `connectFails`, `receive`, `receiveDuringAnswer`, `receiveUnreadable`, `receiveUnreadableResumed`, `receiveLate`, `writeFails`, `writeFailsResumed`, `peerCloses`, `connectionTerminates`. Connection states, frame boundaries, reconnect. | `A/tcp_dns_client_mbt_test.rs`. The events of the TCP manager and of a connection into `TcpDnsClient` under a parent that supervises it. The `Connect`, the `Register`, the bytes of each `Write`, the answers and the failure are compared after every step. | 3 query IDs, 2 waiting queries, 3 responses of 4 pieces each, chunks of 1 to 8 pieces. | Answering after 3 of 4 pieces replies before a full frame arrives. Keeping the pieces of the closed connection answers too early after the reconnect. Clearing the pieces before the response is read loses the answer after a resume. |
| `dns_client.qnt`. `bind`, `send`, `udp_received`, `fallback`, `tcp_answer`, `drop`, `send_failed`, `stop`. Matching, lazy TCP, single completion. | `K/client/dns_client_mbt_test.rs`. `DnsClient` and TCP child, IO bind/receive/send-failed events, stored original questions. | 2 IDs, 2 questions, matching and non-matching sources, TC on/off, 2 client generations. | Omitting source verification accepts a forged reply in `udp_received`. Omitting table removal on completion sends a duplicate reply on the next `tcp_answer`. |
| `dns_id_generator_contract.qnt`. `seed`, `draw`. Fixed-width EnhancedDoubleHash update and output. | `crates/actor/adaptor-std/tests/dns_id_generator_mbt_test.rs`. Make generators until one has the seeds of the walk, and compare the low 4 bits of real `RandomIdGenerator::next_id` output. | Reduced 4-bit update to explore wraparound. Also compare 64-bit updates and 16-bit outputs against upstream fixed vectors. | Reversing update order produces a divergent ID on `draw`. |
| `dns_extension.qnt`. `register`, `load_named`, `route`, `get_cache`, `cleanup_due`, `stop`, `restart`. Shared cache identity and shutdown. | `A/dns_extension_mbt_test.rs`. `ActorSystem` extension registration, system actor, `AsyncDnsDispatch`, real timers. | 2 manager names, 2 registration requests per name, 2 cleanup generations. | Creating a fresh cache on restart breaks `get_cache` identity. Accepting a pre-stop timer sweeps an old generation on `cleanup_due`. |

Save traces that execute every checked action at least once. Reject every negative control in both Quint Verify and Rust MBT, recording the action and observed divergence. Full ID space beyond model bounds, wire name byte layouts, and real OS scheduling are covered by fixed-vector tests, property tests, and loopback tests. Do not use finite-model passes as evidence of network liveness. Register each spec with one file per entry in `quint-verify/`, `mbt-replays/`, and `ledger/mbt-targets/`. For specs registered with `mode: fixture` in `mbt-replays/`, add `scripts/quint_fixtures/<fixture-name>.py` defining `FIXTURE` (`spec`, `out`, `runs`, `fields`, and negative-control `mutants`), generate `*_traces.json` with `python3 scripts/quint_run_fixtures.py <fixture-name>`, and confirm zero diff with `python3 scripts/quint_run_fixtures.py --check <fixture-name>` (an unknown name exits 2 with `unknown fixture(s)`). Record the generated `fixture` and `generator: scripts/quint_run_fixtures.py` in the registry entry. Specs replayed directly with `mode: quint-connect` do not add a fixture module and are excluded from `quint_run_fixtures.py`. Both modes must pass `python3 scripts/check_mbt_gate.py --trace-rules` (the full-registry `python3 scripts/check_mbt_gate.py` fails on pre-existing violations until the #2175 migration completes, so verify in its output that newly added entries have zero violations). Also verify the `MBT replays are selected` output. [One-to-one registration and negative controls (Section 3)](../guides/testing-and-verification.md)

### Three Rust-specific paths

| Aspect | Ordering permutations and expected outcome | Replay |
|---|---|---|
| `in-flight` and deferred callbacks | Trigger timeout, ID reuse, or stale completion after `pop`/receive and before reply. Preserve waiters and reservations for other generations, and deliver at most one reply per request. Match late `Terminated` after receiving a TCP frame by connection generation. | `dns_request_ids`, `dns_client`, `tcp_dns_client_contract` |
| Unexecuted `Drop` after enqueueing | Replay dropping pending port ops, queued timeout/cleanup messages, and in-progress frames via cancel, stop, restart, and panic unwind. `CellLocalState::reset_incarnation` resets cell-owned state at lifecycle boundaries, and the DNS layer clears timers, waiters, pending tables, and frames for that generation. Unconfirmed IDs stay isolated while the client is live, and terminated client generations become unreachable from outside. | `dns_request_ids`, `dns_client`, `dns_extension` |
| Callback reentrancy | Inject a test port that synchronously invokes DNS lookup or stop from completion, cancellation, or reference drop. Pending tables and cache are already updated before the call, preventing lock reentrancy and duplicate replies. Anywhere an `Arc` is passed into registration, test both `Weak::upgrade().is_none()` and `Drop` reentrancy. | `dns_cache`, `dns_client`, `dns_extension` |

### Lean 4 proof targets

The theorem names below are candidate registration names for implementation. Derive `Spec.lean` from Quint-verified invariants and pre/postconditions, and prove them in `Proofs.lean` against definitions extracted by Charon and Aeneas from `fraktor-actor-domain/src/dns/`. Cite the `.qnt` file and action at the top of `Proofs.lean`. Express input comparisons with integers, discriminants, and slice operations. Clocks, actor liveness, locks, sockets, Unicode library internals, and OS randomness properties are covered by MBT and boundary tests. [Lean 4 Guide §1-3](../guides/lean-aeneas.md)

| Planned theorems | Quint and implementation correspondence | Pre/postconditions proved |
|---|---|---|
| `cache_policy_order`, `positive_ttl_is_minimum` | `dns_cache.put`, ordering and selection in `cache::CacheLifetime` | Ordering is total. Selected positive TTL is at most the policy and every answer TTL; `Forever` does not affect the minimum; `Never` and wire TTL 0 expire immediately. |
| `cache_hit_before_deadline`, `sweep_preserves_live_entry`, `sweep_removes_due_prefix` | `dns_cache.get/sweep`, deadline addition, liveness check, single sweep step | Finite TTL addition never wraps, and `now = deadline` is a miss. If the front of the ascending index is in the future, all remaining entries are in the future. Equal-deadline keys can be swept individually, and a stale deadline never removes a newer generation's value. Collection consistency is checked by MBT against real data structures. |
| `search_candidates_total_and_ordered` | `dns_resolution.resolve`, position calculation in `resolution::SearchPlan` | Each suffix appears once in configured order, and the original name appears once at the specified end. An empty search list still yields one candidate, and order flips at the `ndots` boundary. |
| `empty_answer_advances_only_candidate`, `failed_attempt_advances_server`, `resolution_terminal_is_final` | `dns_resolution.answer/timeout/complete`, `ResolutionCursor` transitions and A/AAAA join | Empty success advances within the same server or finishes empty. Failure advances to the first candidate of the next server or fails terminally. Candidate and server indices stay in bounds, terminal states emit zero sends, and dual-family success requires both responses. |
| `reserved_id_is_unique`, `release_requires_matching_completion`, `draws_bounded` | `dns_request_ids.reserve/duplicate/complete/dropped`, reservation and draw count in `request_ids::RequestIds` | Existing reservations are never overwritten, and `DuplicateId` or unconfirmed drops never free a reservation. Only matching normal completion or matching `Dropped` makes an ID reusable. A single allocation draws at most 65,536 times. |
| `udp_fallback_requires_live_expected_id`, `udp_answer_matches_question` | `dns_client.udp_received/fallback`, `exchange::ExchangeDecision` | Fallback triggers only on the expected source, active ID, and TC bit, and selects the saved question. Non-TC acceptance requires question matching and never completes an already settled token again. |
| `after_refines`, `rest_is_shorter`, `round_trip` | `withPieces` of `tcp_dns_client_contract.qnt`, `FrameStep::after` and `LengthPrefix` in `tcp_frame` | For all bytes that have come, the client consumes only the 2-byte length plus body and leaves trailing bytes for the next frame. It consumes zero bytes when incomplete. `u16` encode/decode covers 0..65,535, and a greater length loses its upper bits. |

In each wave that adds proofs, register target definitions and extraction dependencies one target per file in `tools/lean/targets/<Name>.json` (#2426). `lean-verify.yml` reads `tools/lean/targets/` to run extraction and proofs; do not edit `tools/lean/lakefile.lean` or `.github/workflows/lean-verify.yml`. Keep generated outputs and `docs/design/quint-lean-coverage.md` synchronized and verify with `tools/lean/scripts/build.sh lake build`, `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets`, and `uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 7` (unregistered `quint-verify` specs fail only with `--strict-unregistered`; default `--check` validates table consistency and the `status P` cap). Acceptance criteria: zero `sorry` and zero unverified axioms on target theorems. If extraction is difficult, narrow the pure transition called by production code and verify equivalence before and after the split with the same MBT. [fraktor `lean-verify.yml:3-8,55-66`](../../.github/workflows/lean-verify.yml#L3-L66)

## Upstream spec inventory

`actor-tests` under `org/apache/pekko/io` contains 6 unported specs (55 cases) and 6 `green` specs (32 cases). All `unported` entries currently have `cases.total: null`. The counts below come from counting Scala test declarations in v2.0.0 independently of ledger estimates. Loops inside a single case remain internal assertions; for example, the full TCP length round-trip is 1 case covering 65,536 inputs. [Ledger `nodes.yaml:1717-1794`](../../ledger/nodes.yaml#L1717-L1794) [Ledger `nodes.yaml:3214-3294`](../../ledger/nodes.yaml#L3214-L3294) [Ledger `nodes.yaml:6181-6206`](../../ledger/nodes.yaml#L6181-L6206) [Ledger `nodes.yaml:6577-6602`](../../ledger/nodes.yaml#L6577-L6602)

To regenerate declaration lines for any upstream spec path:

```sh
git -C "${PEKKO_CHECKOUT:-./pekko}" show "v2.0.0:$spec_path" |
	rg -n '"[^"\n]+" in (new Setup )?\{'
```

### 55 unported cases

In the table below, Wave 1-4 Rust paths are relative to `crates/actor/kernel/src/kernel/io/dns/`, and Wave 6 paths are relative to `crates/actor/bundle/tests/`. Record a 1:1 mapping between upstream `file:line` and Rust test names in each implementation PR.

| Upstream spec and declaration lines | Cases | Planned Rust test file | Wave |
|---|---:|---|---:|
| [`SimpleDnsCacheSpec.scala`][cache-spec] | 2 | `crates/actor/bundle/tests/simple_dns_cache_spec.rs` | 1 |
| [`dns/internal/AsyncDnsResolverSpec.scala`][resolver-spec] | 22 | `crates/actor/bundle/tests/async_dns_resolver_spec.rs` | 2 |
| [`dns/internal/TcpDnsClientSpec.scala`][tcp-spec] | 8 | `crates/actor/bundle/tests/tcp_dns_client_spec.rs` | 3 |
| [`dns/internal/DnsClientSpec.scala`][udp-spec] | 7 | `client/dns_client_test.rs` | 4 |
| [`dns/internal/AsyncDnsManagerSpec.scala`][manager-spec] | 2 | `async_dns_manager_spec.rs` | 6 |
| [`dns/AsyncDnsResolverIntegrationSpec.scala`][integration-spec] | 14 | `async_dns_resolver_integration_spec.rs` | 6 |

#### `SimpleDnsCacheSpec.scala` and `AsyncDnsManagerSpec.scala`

| Upstream | Behavior observed in Rust |
|---|---|
| `SimpleDnsCacheSpec.scala:32` | Hits at 0 ms and 4,999 ms, and misses at 5,000 ms even before cleanup. |
| `SimpleDnsCacheSpec.scala:50` | After sweeping at the deadline, rewinding the test clock to 0 ms still misses. Rewinding before sweep hits, distinguishing physical eviction. |
| `AsyncDnsManagerSpec.scala:34` | Sending `::1` to the manager returns one `effectivelyForever` AAAA record and empty additionals with zero UDP sends. |
| `AsyncDnsManagerSpec.scala:42` | The cache returned by `GetCache` is the exact same reference as `DnsExt`'s cache. |

#### `AsyncDnsResolverSpec.scala`

| Upstream | Behavior observed in Rust |
|---|---|
| `AsyncDnsResolverSpec.scala:57` | Completes on an empty success from the first server with zero sends to the next server. |
| `AsyncDnsResolverSpec.scala:68` | On failure from the first server, advances to the second server with a different ID. |
| `AsyncDnsResolverSpec.scala:84` | On timeout from the first server, advances to the second server with a different ID. |
| `AsyncDnsResolverSpec.scala:99` | After client `DuplicateId`, retries on the same server with a different ID. |
| `AsyncDnsResolverSpec.scala:117` | Dual-family request sends A and AAAA queries and replies in A then AAAA order. |
| `AsyncDnsResolverSpec.scala:135` | Returns `ResolveFailed` after all servers time out. |
| `AsyncDnsResolverSpec.scala:142` | Returns `ResolveFailed` when all servers fail explicitly. |
| `AsyncDnsResolverSpec.scala:159` | SRV request sends one SRV query and returns an empty success. |
| `AsyncDnsResolverSpec.scala:170` | `127.0.0.1` immediately returns an A record with `effectivelyForever` and zero sends. |
| `AsyncDnsResolverSpec.scala:179` | IPv6 literal immediately returns an AAAA record with `effectivelyForever`, preserves the input name, and sends zero queries including reverse lookups. |
| `AsyncDnsResolverSpec.scala:194` | Returns SRV answers with A additionals, and a second lookup for the same key preserves both. |
| `AsyncDnsResolverSpec.scala:211` | With a 5 s negative TTL, reuses an empty success with zero queries on the second lookup. |
| `AsyncDnsResolverSpec.scala:230` | Reuses a positive response within the record's TTL. |
| `AsyncDnsResolverSpec.scala:249` | With positive TTL `never`, subsequent lookups send fresh queries. |
| `AsyncDnsResolverSpec.scala:275` | Caps positive TTL at 200 ms, reusing while live and re-querying after expiration. |
| `AsyncDnsResolverSpec.scala:306` | On timeout, sends `DropRequest` with the original question. |
| `AsyncDnsResolverSpec.scala:321` | Resolving 10 distinct keys concurrently assigns distinct pending IDs even when the generator returns colliding candidates. |
| `AsyncDnsResolverSpec.scala:350` | Reuses a timed-out query's ID after receiving its `Dropped` confirmation. |
| `AsyncDnsResolverSpec.scala:377` | Skips both generator collisions and client-only collisions so the original waiter and the retry both complete. |
| `AsyncDnsResolverSpec.scala:406` | A retry triggered by `DuplicateId` succeeds within its new timeout even after the old attempt's deadline passes. |
| `AsyncDnsResolverSpec.scala:428` | Coalesces two requesters for the same key into one resolution and replies to both. |
| `AsyncDnsResolverSpec.scala:450` | Delivers failure to both requesters, sends a single query on the next attempt for the same key, and delivers success to both. |

#### `DnsClientSpec.scala` and `TcpDnsClientSpec.scala`

| Upstream | Behavior observed in Rust |
|---|---|
| `DnsClientSpec.scala:38` | Zero TCP connections right after bind and after a normal UDP success. |
| `DnsClientSpec.scala:64` | On a TC response with no question section, forwards the original query to TCP and replies. |
| `DnsClientSpec.scala:88` | Replies `DuplicateId` to a second request with the same ID; emits one UDP send and one reply to the first request. |
| `DnsClientSpec.scala:122` | Discards UDP responses with mismatched ID or question and returns only the matching response. |
| `DnsClientSpec.scala:163` | Replies `Dropped` when the ID is absent, keeps the entry when the ID matches a different name or type, and removes and confirms when both match. |
| `DnsClientSpec.scala:211` | Responses from a different source leave the pending entry intact; the matching source completes it. |
| `DnsClientSpec.scala:250` | `CommandFailed` with a different ID or question leaves the pending entry intact; a matching one returns failure and releases the entry. |
| `TcpDnsClientSpec.scala:32` | Every value in 0..65,535 round-trips through 2 bytes. |
| `TcpDnsClientSpec.scala:40` | Encodes 0, 1, 255, 256, and 65,535 to the expected big-endian byte sequences. |
| `TcpDnsClientSpec.scala:48` | Decodes high-bit inputs as 255, 65,280, 65,535, and 32,896. |
| `TcpDnsClientSpec.scala:56` | Reads length 258 from the first 2 bytes and preserves the remaining bytes. |
| `TcpDnsClientSpec.scala:68` | The next query after `PeerClosed` issues a fresh `Connect`. |
| `TcpDnsClientSpec.scala:94` | A fragmented response returns one answer once all bytes arrive. |
| `TcpDnsClientSpec.scala:115` | Two responses with mixed fragmentation and concatenation return in order for IDs 42 and 43. |
| `TcpDnsClientSpec.scala:141` | Connection disappearance without a close notice fails the client. |

#### `AsyncDnsResolverIntegrationSpec.scala`

| Upstream | Behavior observed over loopback |
|---|---|
| `AsyncDnsResolverIntegrationSpec.scala:75` | Single A record for `a-single.foo.test` with name and `192.168.1.20`. |
| `AsyncDnsResolverIntegrationSpec.scala:86` | Two A records for `a-double.foo.test` (`.21`, `.22`). |
| `AsyncDnsResolverIntegrationSpec.scala:95` | Single AAAA record for `aaaa-single.foo.test` (ending `:1`). |
| `AsyncDnsResolverIntegrationSpec.scala:103` | Two AAAA records for `aaaa-double.foo.test` (ending `:2`, `:3`). |
| `AsyncDnsResolverIntegrationSpec.scala:112` | Two A records (`.23`, `.24`) and two AAAA records (ending `:4`, `:5`) for `a-aaaa.foo.test`. |
| `AsyncDnsResolverIntegrationSpec.scala:126` | External-zone CNAME `a-single.bar.example` and A `192.168.2.20`. |
| `AsyncDnsResolverIntegrationSpec.scala:134` | Same-zone CNAME `a-double.foo.test` and two A records. |
| `AsyncDnsResolverIntegrationSpec.scala:144` | SRV returns `(10, 65534, 5060)` and `(65533, 40, 65535)` with their targets and 86,400 s TTL. |
| `AsyncDnsResolverIntegrationSpec.scala:154` | Resolving the same address twice returns the same A record both times. |
| `AsyncDnsResolverIntegrationSpec.scala:161` | Non-existent name returns an empty answer. |
| `AsyncDnsResolverIntegrationSpec.scala:166` | `many.foo.test` transitions from UDP TC to TCP on the same destination and returns 48 AAAA records. |
| `AsyncDnsResolverIntegrationSpec.scala:173` | `a-single` resolves `a-single.foo.test` with `ndots = 2`. |
| `AsyncDnsResolverIntegrationSpec.scala:185` | `a-single.foo` tries candidates and resolves `a-single.foo.test`. |
| `AsyncDnsResolverIntegrationSpec.scala:197` | `localhost` returns `localhost` and `127.0.0.1` even when `ndots > 0`, with zero DNS sends. |

### 32 `green` cases

Rust paths are relative to `crates/actor/bundle/tests/`. Re-run these existing suites in follow-up PRs.

| Upstream | Ledger and current Rust tests | Declaration lines and contracts |
|---|---|---|
| [`dns/DnsSettingsSpec.scala`][settings-spec] | [3241][ledger-settings], `dns_settings_spec.rs` 10/10 | L42 host default servers, L49 single server, L56 server list, L66 host search, L78 single search, L89 search list, L100 host ndots, L113 ndots, L125 TTL, L142 ID policy. |
| [`dns/internal/DomainNameSpec.scala`][name-spec] | [3268][ledger-settings], `domain_name_spec.rs` 6/6 | L34 uncompressed name, L39 backward pointer, L45 self pointer, L51 cycle, L57 reserved label, L62 truncated name failure. |
| [`dns/IdGeneratorSpec.scala`][id-spec] | [3997][ledger-id], `id_generator_spec.rs` 2/2 | L26 thread-local random, L32 secure random. |
| [`dns/internal/MessageSpec.scala`][message-spec] | [4879][ledger-message], `message_spec.rs` 1/1 | L25 partially read questions and records on TC. |
| [`dns/NameserverAddressParserSpec.scala`][ns-spec] | [4933][ledger-ns], `nameserver_address_parser_spec.rs` 4/4 | L23 IPv4 explicit port, L26 IPv6 explicit port, L31 IPv4 default port, L34 IPv6 default port. |
| [`dns/internal/ResolvConfParserSpec.scala`][conf-spec] | [5685][ledger-conf], `resolv_conf_parser_spec.rs` 9/9 | L27 Kubernetes file, L35 `#` comment, L40 `;` comment, L45 last search, L50 domain, L54 last domain, L60 non-ndots options, L64 tabs and spaces, L68 default ndots 1. |

### JVM and test-environment dependencies

- `InetAddressDnsResolverSpec.scala` was removed in `2b5b3f8f43`, leaving 0 cases in v2.0.0. That removal is the reason for `do_not_port` in the ledger, while `InetAddressDnsResolver` and `InetAddressDnsProvider` remain in upstream Scala core. Verify the generic `SimpleDnsDispatch` contract in Wave 6. [Removal commit][inet-spec-removal] [Ledger `nodes.yaml:4080-4106`](../../ledger/nodes.yaml#L4080-L4106)
- Observe the intent of JVM numeric address formatting and exception logging in Rust. Verify `AsyncDnsResolverSpec.scala:179` by checking the original name, numeric address, and zero reverse lookups, and verify `TcpDnsClientSpec.scala:141` `EventFilter` through failure notification and supervision after connection loss. Replace unresolved-address and host lookups in `DnsClientSpec.scala:36,129,218-219` with two controlled numeric addresses to test matching. Advance TTL and ask waits with a manual clock and timers.
- Replace Docker setup and permissions as test-environment conditions and verify all 14 integration cases over real Rust sockets. `DnsDiscoverySpec`, `DnsServiceDiscoverySpec`, and docs compile examples remain tracked in the existing ledger as consumer suites. [Upstream `DockerBindDnsService.scala:40-146`][bind-service] [Ledger `nodes.yaml:14684-14735`](../../ledger/nodes.yaml#L14684-L14735) [Ledger `nodes.yaml:16766-16821`](../../ledger/nodes.yaml#L16766-L16821) [Exclusion criteria (Section 4)](../guides/porting-and-design.md)

### Owner decisions and escalation items

The items below are not decided in this PR and require owner review before starting implementation or the relevant wave.

**Owner decisions required**

- **Docker test-environment replacement and `excluded` status across the 6 specs.** Whether any JVM- or environment-specific cases remain `excluded` after replacing the Docker BIND server with a Rust loopback fixture (evidence: `DockerBindDnsService.scala:40-146`, `AsyncDnsResolverIntegrationSpec.scala:43-216`, `AsyncDnsResolverSpec.scala:179`, `TcpDnsClientSpec.scala:141`, `DnsClientSpec.scala:36,129,218-219`; recommendation: reproduce all 14 integration cases with a Rust loopback fixture targeting 0 `excluded` cases by default, and request per-case approval with replacement test `file:line` only for unavoidable remainders).
- **Provider selection in Wave 6 startup tests (`inet-address` default and `async-dns` coverage).** Compatibility scope of Pekko's default `inet-address` provider and test setup for explicit `async-dns` startup (evidence: `reference.conf:1192-1225`, `Dns.scala:80-165`, `AsyncDnsManagerSpec.scala:24-48`, `AsyncDnsResolverIntegrationSpec.scala:43-216`; recommendation: preserve default `inet-address` compatibility and obtain a decision on synchronous resolution in `std` vs `no_std` before wiring Wave 6 startup tests).

**Escalation items (areas where Pekko compatibility gaps may remain)**

- **Default `inet-address` resolver in `no_std` environments.** How to position `pekko.io.dns.resolver = "inet-address"` default compatibility in `no_std` builds without OS blocking name resolution (evidence: `reference.conf:1192-1225`, `InetAddressDnsResolver.scala:110-122`).
- **UDP client bind address for IPv6 nameservers (not decided in this PR).** Upstream binds `0.0.0.0:0` (`dns/internal/DnsClient.scala:76`) on an unspecified-family `DatagramChannel.open()` (`Inet.scala:102`). Confirm whether that upstream socket can reach IPv6 nameservers (if yes, substitute a wildcard matching the destination IP family; if no, adding IPv6 reachability introduces behavior absent from upstream) before choosing the Rust bind address (evidence: `dns/internal/DnsClient.scala:76`, `Inet.scala:102`).

### Integration test server

Inside the Rust test process, bind UDP and TCP to the same ephemeral port on `127.0.0.1`. If UDP bind fails on the port acquired by TCP, retry both binds. Start `DnsExt` with explicit nameserver settings only after both sockets are bound. The standalone fixture responds by query name and type for `foo.test` and `bar.example`, copying the query ID into the reply. Do not share expected wire bytes with the production encoder. Mirror upstream BIND zone values and counts, including NXDOMAIN, empty answers, SRV additionals, and compressed names. [Upstream `AsyncDnsResolverIntegrationSpec.scala:36-73`][integration-spec] [Upstream `db.foo.test:11-79`][zone-foo] [Upstream `db.bar.example:11-13`][zone-bar]

`many.foo.test` returns TC over UDP and 48 AAAA records over TCP. Verify matching IDs and questions in the receive log and confirm TCP is unused for normal UDP cases. Replay TCP fragmentation and concatenation deterministically in client specs without relying on OS packet splitting for integration pass/fail. Stop and join the test server task on teardown. Local and CI runs share the same fixture with zero dependency on external DNS, Docker, or fixed ports.

## Phased PRs

Per the design decision (owner-approved, 2026-12-11), Waves 3, 4, and 6 (which depend on TCP #1756 and UDP #1757) are scheduled **after `stream`, `remote`, and `Serialization` (#1759)**, keeping the ledger entries `unported`. Each wave follows the order: RED test ported from upstream spec, clean-room Quint verification, replay of the same trace in Rust, and GREEN production path. Register Lean proofs for updated pure decisions in the same wave. In every PR, verify `bash scripts/check_pr.sh`, `no_std` build (`cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`), crate dependency directions, and `syn checker`. Document test scope and negative controls in the PR body. Update ledger case counts and links in the PR that verifies the implementation.

### Wave 1 · Cache and DNS protocol

- [x] Starting from `main`, add kernel value types `dns/dns_protocol*` and `dns/dns_resource_records*`, `dns/simple_dns_cache.rs`, and domain `dns/cache*`. Reuse existing TTL settings types and the raw parser.
- [x] Verify `SimpleDnsCache` reads and sweeps with a manual clock covering multiple keys, overwrites, equal deadlines, and exact boundaries. Pass the 2 `SimpleDnsCacheSpec` cases, `simple_dns_cache_contract.qnt` MBT, and cache Lean theorems.
- [ ] Verify in public value and `cached` tests that reading a live entry invokes zero port calls beyond the clock and a sweep takes every due deadline of an overwritten key out of the index.

### Wave 2 · Resolver and ID reservation

- [x] On top of Wave 1, add kernel `dns/resolver/` and domain `dns/resolution*` and `dns/request_ids*`. Replace DNS query peers with `TestProbe` and drive the real kernel mailbox, timers, and waiter table.
- [x] Pass all 22 `AsyncDnsResolverSpec` cases, `dns_resolution_contract.qnt` and `dns_request_ids_contract.qnt` MBT, and candidate, failover, and ID Lean theorems. Verify by query count that two requesters for the same key start one resolution and a retry after failure starts a new one.
- [x] Check uppercase candidates, trailing dots, duplicate search domains, invalid or zoned numeric IPs, and dual-family completion order against upstream observations. Bring any compatibility boundary differences to design review with reproduction results.

### Wave 3 · DNS wire format and TCP client

- [ ] Depends on Wave 1 and the shared IO infrastructure and TCP implementation from #1756. Confirm availability of `Connect`, `Connected`, `Register`, `Write`, `Received`, failure, and close notifications from #1756.
- [x] Implement kernel wire format, `dns/resolver/tcp_dns_client.rs`, and domain `dns/tcp_frame*`. Pass all 8 `TcpDnsClientSpec` cases, `tcp_dns_client_contract.qnt` MBT, and frame-length Lean theorems. Keep existing `MessageSpec`, `DomainNameSpec`, and compressed-pointer CNAME/SRV fixtures green.
- [ ] Run a loopback test sending 2 frames across split reads and confirm both responses arrive in order over one connection.

### Wave 4 · UDP client and TCP fallback

- [ ] Depends on Waves 2 and 3 plus the UDP implementation from #1757 (which builds on #1756 shared IO). Confirm availability of `Bind`, `Bound`, `Send`, `Received` (with sender), failure notices, and `Unbind`.
- [ ] Add kernel `dns/client/dns_client.rs`, related messages, and domain `dns/exchange*`. Pass all 7 `DnsClientSpec` cases, `dns_client.qnt` MBT, and UDP matching and TC decision Lean theorems.
- [ ] Send one normal UDP query and one TC-to-TCP fallback over the real path, verifying 0 TCP connections for normal UDP and 1 TCP connection plus 1 reply for TC. Include mismatched source, stale generation, pre-bind stash, and shutdown as negative controls.

### Wave 5 · Default ID generator

- [x] Independently of other waves from `main`, implement `src/id/` in the std adaptor. Add `EnhancedDoubleHash` state to the existing `RandomIdGenerator`. Mirror signed 64-bit JVM wrapping arithmetic and initialize from the existing OS RNG. Distinguish generator update failures from seed acquisition failures. [Upstream `dns/IdGenerator.scala:69-93`][id-generator]
- [x] Pass `dns_id_generator_contract.qnt` and MBT, fixed-seed comparison against upstream output sequences, and the 2 existing `IdGeneratorSpec` cases. Confirm shared callers advance state once per draw. Together with Wave 2's reservation proofs, exclude cryptographic randomness claims from test pass criteria.

### Wave 6 · Extension and std/Tokio integration

- [ ] Depends on Waves 4 and 5, both adaptors from #1756 and #1757, and default dispatchers from #1511. Add kernel `dns.rs`, `dns/extension*`, `dns/provider/`, `dns/dispatch/`, bundle composition, and integration tests.
- [ ] Include the provider selection decided under [Owner decisions and escalation items](#owner-decisions-and-escalation-items) in startup tests. Exercise `Resolve`, `cached`, and named extensions through public `IO(Dns)`, and verify the 2 `AsyncDnsManagerSpec` cases, 14 `AsyncDnsResolverIntegrationSpec` cases, and `dns_extension.qnt` MBT. Run the same DNS fixture under both the default std build and `--features tokio`.
- [ ] Confirm 0 DNS sends on cache hits, 0 extra actors on repeated lookup of the same named extension, and 0 leftover timers or sockets after stop. Record all 55 case mappings and results in the ledger and re-run the 32 existing cases.

[pekko-io]: https://github.com/apache/pekko/tree/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/
[pekko-specs]: https://github.com/apache/pekko/tree/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/
[config-router]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L350-L367
[config-provider]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1192-L1225
[config-id]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1276-L1282
[config-async]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1224-L1282
[dns-api]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Dns.scala#L36-L183
[dns-protocol]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/DnsProtocol.scala#L39-L126
[io-apply]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/IO.scala#L24-L36
[inet-datagram]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Inet.scala#L102
[simple-manager]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SimpleDnsManager.scala#L25-L67
[async-manager]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsManager.scala#L39-L110
[provider]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/DnsProvider.scala#L26-L45
[async-provider]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsProvider.scala#L27-L30
[resolver]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L90-L458
[resolver-cache]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L135-L150
[resolver-shortcut]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L57-L175
[resolver-search]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L349-L369
[resolver-failover]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L337-L425
[resolver-family]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L428-L458
[resolver-id]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L224-L305
[udp-client]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DnsClient.scala#L35-L260
[tcp-client]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala#L29-L118
[cache]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala#L35-L140
[cache-sweep]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala#L86-L140
[cache-order]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/package.scala#L35-L47
[cache-policy]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/CachePolicy.scala#L45-L70
[dns-settings]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/DnsSettings.scala#L61-L166
[id-generator]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala#L55-L93
[question]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/Question.scala#L25-L40
[wire]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DnsMessage.scala#L38-L175
[wire-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DnsMessage.scala#L87-L135
[wire-name]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DomainName.scala#L39-L79
[wire-records]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/DnsResourceRecords.scala#L42-L181
[inet-resolver]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/InetAddressDnsResolver.scala#L110-L122
[inet-spec-removal]: https://github.com/apache/pekko/commit/2b5b3f8f43
[cache-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala#L30-L77
[manager-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsManagerSpec.scala#L24-L48
[resolver-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala#L56-L491
[udp-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/DnsClientSpec.scala#L38-L294
[tcp-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala#L29-L159
[integration-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/AsyncDnsResolverIntegrationSpec.scala#L43-L216
[settings-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/DnsSettingsSpec.scala#L42-L147
[name-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/DomainNameSpec.scala#L34-L67
[id-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/IdGeneratorSpec.scala#L26-L38
[message-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/MessageSpec.scala#L25-L39
[ns-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/NameserverAddressParserSpec.scala#L23-L37
[conf-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/ResolvConfParserSpec.scala#L27-L72
[bind-service]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/DockerBindDnsService.scala#L40-L146
[zone-foo]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/bind/etc/db.foo.test#L11-L79
[zone-bar]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/bind/etc/db.bar.example#L11-L13
[ledger-settings]: ../../ledger/nodes.yaml#L3241-L3294
[ledger-id]: ../../ledger/nodes.yaml#L3997-L4023
[ledger-message]: ../../ledger/nodes.yaml#L4879-L4905
[ledger-ns]: ../../ledger/nodes.yaml#L4933-L4959
[ledger-conf]: ../../ledger/nodes.yaml#L5685-L5711
[issue-dns]: https://github.com/fraktor-io/fraktor-rs/issues/1758
[issue-tcp]: https://github.com/fraktor-io/fraktor-rs/issues/1756
[issue-udp]: https://github.com/fraktor-io/fraktor-rs/issues/1757
