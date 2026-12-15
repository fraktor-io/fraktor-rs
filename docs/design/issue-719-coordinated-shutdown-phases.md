# #719: `CoordinatedShutdown` phase graph and typed settings

English | [日本語](./issue-719-coordinated-shutdown-phases.ja.md)

Sub-issue [#719](https://github.com/fraktor-io/fraktor-rs/issues/719) of [#203](https://github.com/fraktor-io/fraktor-rs/issues/203). Upstream is Pekko v2.0.0 `CoordinatedShutdown.scala` and `CoordinatedShutdownSpec.scala`. Ports 7 cases: 1 through 3, 15 through 17, and 21. Because this covers only static configuration and sorting with no state transitions, no Quint spec is written.

## Placement and shape

Place everything in `kernel::actor_system::coordinated_shutdown` inside the `no_std` kernel.

- Input is `CoordinatedShutdownConfig` (public fields). `Default` mirrors `pekko.coordinated-shutdown` in `reference.conf`. Per-phase input uses `ShutdownPhaseConfig` and per-reason overrides use `ShutdownReasonOverride`, representing omitted values as `None`.
- `CoordinatedShutdownSettings::try_from(config)` validates and constructs settings. It fills phase defaults (global timeout, `recover = true`, `enabled = true`), truncates timeouts to milliseconds, and runs the same depth-first topological sort as upstream. Errors use `CoordinatedShutdownSettingsError`, distinguishing upstream's two exceptions: the invalid combination `run-by-actor-system-terminate=on` with `terminate-actor-system=off` (case 21) returns `Configuration(ConfigurationException)` (upstream `ConfigurationException`), and phase cycles return `PhaseCycle` (upstream `IllegalArgumentException`). Existing `defaults()`, `with_close_actor_system_timeout`, and `Setup` stay unchanged.
- Expose validated values through public accessors, scoped to what sub-issues B and C use: `ordered_phases()`, `phases()` (`ShutdownPhase`'s `depends_on`, `timeout`, `recover`, `enabled`), reason-taking `terminate_actor_system`, `exit_process`, `exit_code`, and `run_by_shutdown_hook`, `run_by_actor_system_terminate`, `close_actor_system_timeout`. Phase execution and system shutdown in sub-issues B and C read these values. Only `depends_on` is unused by sub-issues B and C, but it mirrors upstream `Phase.dependsOn` (`Phase` is `private[pekko]` in v2.0.0) and is the exact property asserted by case 15, so keep it.
- Reasons implement the `Reason` trait (`Any + Send + Sync + Debug`). Override keys use the reason's `TypeId`, corresponding to upstream class names. This PR adds only `ClusterDowningReason` and `ClusterJoinUnsuccessfulReason`, which default overrides reference.

## Test observations

Tests use public APIs only (no test-only hooks in production code). Cases 1 and 2 feed phase graphs into `CoordinatedShutdownConfig::phases` and inspect `ordered_phases()` ordering and `try_from` failures, exercising the same sort through settings validation rather than calling upstream's `topologicalSort` directly. Cases 3, 16, and 17 verify default settings; case 15 verifies `phases()` fields; case 2 verifies `PhaseCycle`; case 21 verifies `Configuration`.

Upstream rejects cycles during extension creation and rejects the invalid flag combination during `ActorSystem.Settings` creation, both causing `ActorSystem` construction to fail. In this port, construction of the settings value itself fails earlier, which still prevents the system from starting with invalid settings and is not counted as a divergence from upstream.

## Not included

- `test_support` observation hooks from an earlier design are omitted per the owner decision (no test-only code in production).
- No wrapper type (`PhaseName`) for phase names. Upstream does not validate names or constrain their range or format, so plain strings are used.
- Internal `CoordinatedShutdown` and `init` have no production callers at this stage and are deferred to sub-issue B.
