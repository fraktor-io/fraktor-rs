# Migration to Pekko v2.0.0 (Batch 2): UnsynchronizedByteArrayInputStreamSpec and ActorSystemScala213PlusSpec

English | [日本語](batch-2.ja.md)

This record follows Batch 1 ([batch-1.md](batch-1.md)). The verification method, upstream SHAs, and merge base are identical to Batch 1.

## UnsynchronizedByteArrayInputStreamSpec (G0issue147)

### Upstream changes

- Tests: `a5cf13f26c` #3541 expanded 3 cases to 14 cases and added assertions (`available() == 0`, `skip(Long.MaxValue) == 0`, `available() == 0`) to the existing "support skip with large value" case.
- Implementation (`actor/src/main/java/org/apache/pekko/io/UnsynchronizedByteArrayInputStream.java`):
  - `skip` now stops at end of stream. The divergence recorded in G0issue147 ("position after skip exceeding remaining bytes", where upstream previously advanced by `n`) was resolved in v2.0.0; the port already stopped at end of stream.
  - Negative `skip` throws `IllegalArgumentException`.
  - Overrode `readAllBytes`, `readNBytes`, `skipNBytes`, and `transferTo`. The `(data, offset, length)` constructor clamps bounds and rejects negative values.

### Decisions

On 2026-11-25, the initiator approved Option A: extend `ByteStringInputStream`, keep existing signatures, and do not add signed adapters or shared mutable buffers.

The 2 cases that cannot be expressed faithfully in Rust were approved as exclusions by the owner (`j5ik2o`). The owner's decision ("approve both as exclusions and add substitute tests") is recorded in `cases.excluded` with `approved_by: j5ik2o` and `approved_at: 2026-11-25`. History: both cases were initially recorded under `cases.not_built`, then retracted back to undecided (`red`, 14/12/12) before the owner formally approved them as exclusions. All prior `not_built` and earlier approval entries were removed.

### 12 ported cases

| Case | Red (`ac213f2`) | Green (`0e546f4`) |
|:---|:---|:---|
| support mark and reset | Existing | pass |
| support skip | Existing | pass |
| support skip with large value (extra assertions) | E0599 (`available` missing) | pass |
| support skipNBytes | E0599 | pass |
| support read into array | E0599 | pass |
| support readAllBytes | E0599 | pass |
| support readNBytes(int) | E0599 | pass |
| support readNBytes(byte[], int, int) | E0599 | pass |
| support transferTo | E0599 | pass |
| support offset and length constructor | E0599 | pass |
| clamp offset and length to the array bounds | E0599 | pass |
| behave like java.io.ByteArrayInputStream under randomized operation sequences | E0432 and E0599 | pass |

- Red: `cargo test -p fraktor-actor --test unsynchronized_byte_array_input_stream_spec` exited 101 with 1 E0432 (`EndOfStreamError` and `IndexOutOfBoundsError` missing) and 39 E0599 errors.
- `9ed149b` fixed a borrow error (E0502) in the test previously masked by name-resolution errors, without changing test semantics.
- Green: 12 passed.

### Added public APIs and rationale

Existing function signatures and behavior are unchanged. The kernel remains `no_std` and uses only `alloc::vec::Vec`.

| Public API | Java equivalent | Rationale (consuming cases) |
|:---|:---|:---|
| `ByteStringInputStream::available` | `available()` | skip with large value, skipNBytes, readAllBytes, constructor, clamp, randomized |
| `skip_n_bytes(usize) -> Result<(), EndOfStreamError>` | `skipNBytes(n)` | skipNBytes, randomized (op 8) |
| `read_range(&mut [u8], usize, usize) -> Result<Option<usize>, IndexOutOfBoundsError>` | `read(b, off, len)` | read into array, randomized (op 2) |
| `read_all_bytes() -> Vec<u8>` | `readAllBytes()` | readAllBytes, constructor, clamp, randomized (op 3) |
| `read_n_bytes(usize) -> Vec<u8>` | `readNBytes(len)` | readNBytes(int), constructor, randomized (op 4) |
| `read_n_bytes_into(&mut [u8], usize, usize) -> Result<usize, IndexOutOfBoundsError>` | `readNBytes(b, off, len)` | readNBytes(byte[], int, int), randomized (op 5) |
| `transfer_to(&mut Vec<u8>) -> usize` | `transferTo(out)` | transferTo, randomized (op 9); because kernel lacks `std::io::Write`, output targets a byte `Vec` |
| `byte_string::EndOfStreamError` | `EOFException` | `skip_n_bytes` failure |
| `byte_string::IndexOutOfBoundsError` | `IndexOutOfBoundsException` | Out-of-bounds in `read_range` and `read_n_bytes_into` |

The `(data, offset, length)` constructor is represented by the existing `ByteString::from_array(data, offset, length).as_input_stream()`, which clamps bounds identically.

### Randomized case

- Upstream applies the same randomized sequence to both this stream and `java.io.ByteArrayInputStream`, comparing return values, exceptions, buffer contents, and `available()`.
- The port includes two test-local helpers:
  - `JavaRandom`: reproduces `java.util.Random` (wrapped by `scala.util.Random`) with the same seed `20260922`. The first 3 iterations of draws (`nextInt(48)`, `nextBytes`, `nextBoolean`, `nextInt(13)`, `nextInt(8)`, `nextInt(6)`) matched the public API output of `java.util.Random` on a Java 26 JVM.
  - `ByteArrayInputStreamModel`: reference model of JDK `ByteArrayInputStream`, matching `InputStream`'s default `skipNBytes` behavior.
- For branches generating negative values outside `usize`, the test consumes the RNG draws (keeping subsequent draws aligned) and skips only the operation. Upstream never advances either stream in those branches (both throw or both are no-ops), so both states stay synchronized.

| op | Skipped condition | Upstream behavior |
|:--|:--|:---|
| 2 (`read(b, off, len)`) | `off == -1` or `len == -1` | Both throw `IndexOutOfBoundsException` |
| 4 (`readNBytes(len)`) | `len == -1` | Both throw `IllegalArgumentException` |
| 5 (`readNBytes(b, off, len)`) | `off == -1` or `len == -1` | Both throw `IndexOutOfBoundsException` |
| 7 (negative `skip`) | `n > 0` | Reference returns 0; upstream stream throws `IllegalArgumentException` (documented upstream difference) |
| 8 (`skipNBytes(n)`) | `n == -1` | Both are no-ops |

All non-negative out-of-bounds arguments, zero lengths, reads at end of stream, and `mark`/`reset` operations remain enabled.

### 2 excluded cases (owner-approved)

| Case (v2.0.0) | Upstream location and observation | Why it cannot be written equivalently in Rust | Substitute verification (not counted in ledger) |
|:---|:---|:---|:---|
| not copy the backing array | `actor-tests/src/test/scala/org/apache/pekko/io/UnsynchronizedByteArrayInputStreamSpec.scala` L165-171: mutates the first byte of the backing array after creating the stream and observes the new value from `read()` | The port's stream reads the copy created by `ByteString::from_array`, so external mutation is invisible. Safe Rust disallows mutating a borrowed array, and no shared mutable buffer is added to the public API. | `building_a_stream_does_not_copy_the_bytes_of_the_byte_string` in `crates/fraktor-actor/tests/byte_string_input_stream_no_copy_test.rs`: uses only the public API with a dedicated test-binary counting allocator to confirm `as_input_stream` does not copy the byte slice. Isolated in its own test file with a ceiling of 1/16 of input length (avoiding exact byte guarantees). Holds for both single-chunk and two-chunk concatenated `ByteString`s. |
| reject negative skip | Same file, L66-70: `skip(-1)` throws `IllegalArgumentException` | `skip` takes `usize`, so negative arguments do not compile and runtime rejection cannot be expressed. | `compile_fail` doctest on `ByteStringInputStream::skip` (`skip(-1)`, run via `cargo test --doc`) plus `skip_at_its_boundaries_zero_exactly_the_rest_and_past_the_rest` in `byte_string_input_stream_test.rs` (`skip(0)`, exact remaining, past remaining, `usize::MAX`). |

- Measurement (public API only, counting allocator): a 1 MiB `ByteString::from_array` allocates 1,048,608 bytes (range copy), whereas `as_input_stream` allocates only 32 bytes and shares the backing buffer via `Arc`.
- Negative controls: mutating `as_input_stream` to copy the array fails the substitute test (allocating 2,097,200 bytes for 1 MiB). Locally verified that `skip(-1)` fails with E0600 while `skip(1)` compiles, confirming the `compile_fail` doctest fails for the type reason.
- Ledger: node is `green`, `verified_against: v2.0.0`, `cases` is 14 total / 12 ported / 12 passing, with the 2 approved exclusions above satisfying `ported + approved excluded == total`.

### Negative controls

| Mutation | Result |
|:---|:---|
| `read_n_bytes` ignores length | `readNBytes(int)` and `randomized` fail |
| `skip_n_bytes` returns `Ok` when bytes are insufficient | `skipNBytes` and `randomized` fail |
| Range check shifted from `<=` to `<` | `read into array`, `readNBytes(byte[], int, int)`, and `randomized` fail |
| `read_range` ignores offset | `read into array`, `readNBytes(byte[], int, int)`, and `randomized` fail |
| `available` counts only the current chunk | Spec passes (upstream uses 1 array); 3 concatenated-chunk unit tests fail |

### Non-upstream regression tests (not counted in ledger)

Added 4 unit tests to `byte_string_input_stream_test.rs` (`8be22e8`) covering concatenated `ByteString`s: `available`, bulk reads, `skip_n_bytes` crossing chunk boundaries, and verifying out-of-bounds calls do not advance the stream.

## ActorSystemScala213PlusSpec (G0issue99)

- Correction to prior survey report: the file was not deleted in v2.0.0. It did not exist at the merge base `0ca804c7af`. Upstream #2486 (`ActorSystem.close`) added it as a new `scala-2.13+` file on `1.x` (`3be76d1be7`) and placed the same case ("Scala's Using automatically terminates ActorSystem") inside `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala` on `2.0` (`d5ee8a63e3`). The test body is identical.
- The Rust test `crates/fraktor-actor/tests/actor_system_scala213_plus_spec.rs` was kept with its header updated to note the destination (`6dcfe2d`). 1 passed.
- Ledger: the old-ID node remains `green`, `v1.7.1`, `1/1/1` as history and continues to appear under `--list-unverified`. The `ActorSystemSpec` node (`unported`, 20 cases in v2.0.0) stays `unported`. The single ported case is recorded only here and is not double-counted. Mechanical handling of retirement and carryover is deferred to a separate diff after #166 merges to `main`.

## PR #168 review responses

Scope was narrowed on 2026-11-25 by initiator decision. PR #168 was limited to the 12 Rust cases, 2 owner-approved exclusions, their substitute verifications, ledger updates, and this record. Tooling changes for mixed `not_built` accounting and Scala case-count detection (`rollup.py`, `verify_red.py`, `excluded_approvals.py`, `scala_headings.py`, `facet`) were moved to preservation branch `j5ik2o/pekko-2-ported-migration-2-tools` (`3093f84`) because they are unneeded for recording the 12 cases and still await design decisions.

| Comment | Action |
|:---|:---|
| CodeRabbit `r4689121567`: `available()` remaining sum can overflow on 32-bit targets | Fixed. Changed `ByteIterator::remaining` to saturating addition (clamping at `usize::MAX`). Test in `9570f7f` (red), fix in `606610b`. |
| CodeRabbit `r4689121572`: small `read_n_bytes` scans all chunks | Fixed. Added `remaining_up_to(limit)` to stop once the requested length is reached (0 bytes scans nothing). Same commit. |
| CodeRabbit `r4689121577`: move "not copy the backing array" to exclusions | Excluded per owner approval (see Decisions above). |
| CodeRabbit `r4689121595`, `r4689121586`, and independent review (Scala case counting, exclusion checks) | Out of scope for this PR; tracked on the preservation branch for those tooling changes. |
