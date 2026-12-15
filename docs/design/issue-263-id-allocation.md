# #263 Interrupt-safe ID allocation

English | [日本語](./issue-263-id-allocation.ja.md)

On targets without 64-bit atomic operations, enter a critical section only while allocating an ID. Counters are independent per purpose and shared across `ActorSystem` instances for each purpose. On targets with 64-bit atomic operations, `ActorRef` IDs and anonymous child names remain unique under the operational assumption that no counter exhausts 64-bit numbers during its lifetime. Allocation does not require adding `Arc` to actors, refs, or lists.

## 1. Current design and the interrupt deadlock condition

The assumptions of the initial design draft (`293ebd1`) were checked against `main` (`96210eb`). Line numbers below refer to that `main` commit. Files in the table live under `crates/fraktor-actor/src/`. All three counters start at 0 and return the value before the update.

| Purpose | Allocation site | Callers and use of the number |
|---|---|---|
| Anonymous child name | Advances `NEXT_SPAWN` with relaxed `fetch_add` in `kernel/executor/executor_value.rs:70,99-101` | Prefixes the number with `$` at lines 2086, 2137, 2458, 2521, and 3320 of the same file |
| `ActorRef` identity | Same addition on `NEXT_ID` in `kernel/actor_ref/actor_ref_value.rs:275,278-285`; `next_actor_ref` creates a ref with generation 0 | Guardians at `executor_value.rs:657-659`, refs at lines 973, 1121, 1874, 2171, 3324, and 4429, and reply targets at `adaptor/ask_future.rs:285`. `ActorRef` equality compares the `(id, generation)` pair (`actor_ref_value.rs:303-306`) |
| `NodeId` owning list | Advances `NEXT_LIST` with `fetch_update` and `checked_add` in `kernel/double_linked_list/double_linked_list_value.rs:31,85-90` | Public `DoubleLinkedList::new` and `Default` calling it (line 376). Node numbers within the same list advance separately at line 312 |

Commit `662c851` (PR #262, stage 0 of #234) replaced `core` `AtomicU64` with `portable-atomic`. `crates/fraktor-actor/Cargo.toml:16` enables `fallback` and `critical-section`. `Cargo.lock:98-101` pins version 1.15.0. The `rustc` cfg for `thumbv7em-none-eabihf` has atomic widths 8, 16, 32, and ptr. In `portable-atomic` `src/imp/mod.rs:344-381`, because pointer CAS exists, 64-bit operations select the lock-based fallback. Enabling the `critical-section` feature alone does not change that selection.

In `src/imp/fallback/seq_lock_common.rs:14-42` of the same version, a writer acquires `LOCKED` via `swap`, and subsequent writers spin waiting for release. Masking interrupts first requires a privileged cfg. In the current normal build, if a single-core thread is preempted right after acquiring the lock and an interrupt handler calls the same allocator, the original writer cannot release the lock until the handler returns. Strengthening `Relaxed` does not change this execution order.

The embassy adaptor is planned for later implementation. Current CI (`.github/workflows/ci.yml:98-103`) only runs type checking on `thumbv7em`, so the stall condition above is derived from the dependency source code.

## 2. Comparison of allocation approaches

| Option | Uniqueness and interrupt progress | `std` cost, public API, and #234 ownership |
|---|---|---|
| 32-bit CAS | Packing generation and number into one word lets interrupts update it, but total pairs are capped at 2^32. Splitting upper and lower words allows reentrancy mid-carry to reissue an old-generation number. | Native 64-bit `std` can stay as is. Practical cap drops even if the public type stays `u64`. No `Arc` needed. |
| **Critical section only when 64-bit atomics are absent** | Reads and updates the full `u64` atomically. Target interrupts run after the update. Interrupts are masked only across read, check, and write. | Native 64-bit keeps relaxed atomic updates. Non-64-bit targets enter a critical section once per allocation. Preserves public signatures and `Arc` placement. The final binary selects the locking implementation for its environment. |
| Move counters into `ActorSystem` | Starting each system from 0 makes refs from different systems compare equal. Requires separate unique system IDs, and interrupts targeting the same system still need exclusion. | Reduces contention across `std` systems. Passing a system to standalone lists changes the API. Distributing an allocator via `Arc` to every ref spreads shared ownership outside #234 boundaries. |

### Option to keep using existing `AtomicU64` (Advice A)

Another candidate for #263 is changing `portable-atomic` build settings. Where privileged instructions are available, `portable_atomic_unsafe_assume_privileged` masks interrupts before taking the fallback lock. On a single-core target where privileged instructions mask all relevant interrupts, `unsafe-assume-single-core` is also an option. Both fail to compile if enabled alongside `portable-atomic` 1.15.0's `critical-section` feature (README lines 149-150). That approach only works when the entire downstream dependency graph disables the feature and the runtime guarantees those assumptions. A general-purpose kernel should not make that assumption, so we adopt the option that lets downstream binaries pick the exclusion implementation only for unsupported atomic widths.

## 3. Allocator and downstream link contract

Pass an initial value to a private allocator inside the kernel and use it from each of the three statics. Each call returns the value before the update. By owner decision, `cfg(target_has_atomic = "64")` keeps the existing atomic operations.

| Target and purpose | Update method | Behavior at `u64` upper limit |
|---|---|---|
| Native 64-bit `NEXT_ID` and `NEXT_SPAWN` | `portable_atomic::AtomicU64::fetch_add(1, Relaxed)` | After returning `MAX`, the internal value wraps to 0. Because the next call would reissue 0, operation assumes each purpose never exhausts all numbers. |
| Native 64-bit `NEXT_LIST` | Existing `fetch_update(Relaxed, Relaxed, ...)` with `checked_add(1)` | Last returned value is `MAX - 1`. Subsequent calls keep the value at `MAX` and panic with the existing message. |
| All three purposes on targets without 64-bit atomics | Read old value inside `critical_section::Mutex<core::cell::Cell<u64>>`, write back only when `checked_add(1)` succeeds | Last returned value is `MAX - 1`. Subsequent calls keep the value at `MAX` and panic after leaving the critical section. `NEXT_LIST` keeps its existing panic message. |

On targets without 64-bit atomics, add `critical-section` 1.2 as a direct dependency. String formatting and ref construction happen outside the critical section. On both target classes, `NEXT_LIST` can create `2^64 - 1` lists starting from 0. During implementation, align the public documentation of `DoubleLinkedList::new` with this count.

Below are measured values of the allocation loop from the counter-review. In a release build on Apple M4 Pro, `aarch64-apple-darwin`, `rustc` 1.100.0, and `portable-atomic` 1.15.0, each thread updated the same counter one million times. Each method was warmed up and measured 7 times in alternating order; medians are reported.

| Threads | `fetch_add` -> checked `fetch_update` (ns/op, run 1) | Same measurement, run 2 |
|---|---:|---:|
| 1 | 1.87 -> 1.90 | 1.84 -> 1.86 |
| 4 | 8.21 -> 15.12 (1.84x) | 9.36 -> 13.63 (1.46x) |

Checked `fetch_update` can retry CAS under contention. These numbers measure only single allocation cost; overall actor creation and message delivery time were not measured.

**Migration for existing `no_std` users.** A downstream `thumbv7em` binary that disables default features of `fraktor-actor` and only calls public `DoubleLinkedList::<u8>::new()` now requires a `critical-section` provider. On `main` at the time of the initial draft (`0ca2c2f`), final linking succeeded without a provider. A prototype replacing the three counters passed library type checking, but final linking of the same downstream binary failed with unresolved `_critical_section_1_0_acquire` and `_critical_section_1_0_release`. Existing applications should use the implementation already provided by their HAL, or link one suitable for their environment into the final binary. On single-core Cortex-M, use a HAL implementation that masks all normal interrupts that may call the allocator and restores the previous state. Allocation from NMI or HardFault is out of scope. Multi-core targets require an implementation that also synchronizes across cores. For `std` builds without 64-bit atomics, wire the crate's `std` feature to `critical-section`'s `std` implementation. Keep the kernel branch strictly on atomic width.

**Reflecting in the parent design (Advice B).** Alongside implementation, add an exception to #234 §3.2 C1 stating that when 64-bit atomics are unavailable, these three counters update inside a critical section whose implementation is provided by the environment. Record the same branch and HAL responsibility in the §3.7 embassy table, and use the §4 ordering for adaptor interrupt inputs. Keep the stage 0 text as the historical record of that stage.

The same inspection found the same stall condition on FSM's `NEXT_INSTANCE` (`kernel/actor/fsm.rs:74,167`, initial value 1). Move that counter while preserving its initial value in the stage that enables FSM on embassy. `count` in `arrival_notice.rs` counts notifications and will be reviewed as a separate path when introducing the adaptor. Fixing these three counters alone does not guarantee interrupt safety across the entire kernel.

## 4. Implementation acceptance criteria (on macOS)

- **Host boundary tests (Advice C).** For each purpose, initialize a test instance using the production update operation at `u64::MAX - 1`. On native 64-bit targets, `NEXT_ID` and `NEXT_SPAWN` yield `MAX - 1`, `MAX`, and `0` across three calls. Native 64-bit `NEXT_LIST` and all three purposes in the critical-section variant yield `MAX - 1` on the first call and panic on the second and third calls while leaving the internal value at `MAX`. Verify the existing panic message for `NEXT_LIST`. Compile the critical-section body into the kernel only on targets without 64-bit atomics. `scripts/issue-263/irq-model` compiles the same source into a separate binary and runs it with a test provider on the host and on `armv5te` under `qemu-user` (CI `id-allocator` job, #986).
- For 32-bit carry, start at `0xffff_ffff` and verify the next two values are `0xffff_ffff` and `0x1_0000_0000`. Collect values drawn by multiple threads from one instance, sort them, and verify a contiguous sequence from the initial value with no gaps or duplicates. Verify through public entry points that refs from different systems do not collide and that a list rejects a `NodeId` from another list.
- **Interrupt ordering (Advice D).** In the macOS model, start with the outer mask unmasked, have a thread read the old value `n`, and mark an IRQ using the same counter pending before the thread writes back. Verify that the IRQ stays deferred, the thread receives `n`, the IRQ runs after exiting the critical section and receives `n + 1`, and both complete within the deadline. When already masked outside, verify the IRQ remains pending after the inner release and receives `n + 1` only after the outer unmask. This distinguishes cases where the IRQ allocated first.
- **Final link for `thumbv7em`.** On macOS, pass `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`, then depend on it with `default-features = false` from a separate `no_std` binary. Provide an entry function, panic handler, and allocator, and call `core::hint::black_box(DoubleLinkedList::<u8>::new())` in the entry function so allocation stays live for linking. For single-core Cortex-M, enable `critical-section-single-core` on `cortex-m` 0.7.10 and include the provider with `extern crate cortex_m;`. With entry function `entry`, the acceptance criterion is that `RUSTFLAGS="-C link-arg=--entry=entry" cargo build --release --target thumbv7em-none-eabihf` succeeds downstream and produces an ARM EABI executable ELF. Inspect the generated code on the allocation path for the sequence acquire, update, release; if inlined, confirm the update sits between mask and restore. The counter-review prototype included this provider on macOS and confirmed generation of a statically linked 32-bit ARM EABI5 executable ELF.

Whether both allocations complete when an IRQ reenters the same counter on real Cortex-M hardware has not been measured and remains unverified. Interrupt latency under masking is also unmeasured. Accordingly, the acceptance scope here is limited to macOS tests, `thumbv7em` cross-linking, and generated-code inspection.

## 5. Pekko differences list

One row is required as an environment difference. In Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:389-396`, `uid` uses a `ThreadLocalRandom` `Int` and redraws only on 0, without collision checks against past UIDs. Fraktor's counter distinguishes separately created refs. The JVM has no upstream counterpart for Cortex-M interrupt masking. Ahead of the PR introducing the difference, the proposed row based on #263 is shown below.

| Category | Topic | Upstream line | Fraktor behavior | Issue | Removal stage / target PR | Status |
|---|---|---|---|---|---|---|
| Environment difference (`no_std` interrupts) | ID allocation on targets without 64-bit atomics | No interrupt exclusion counterpart. `uid` usage is at `ActorCell.scala:389-396` | Briefly defers target interrupts while updating the per-purpose `u64`. The runtime environment supplies the exclusion implementation. | #263 | Kept as environment-specific | — |
