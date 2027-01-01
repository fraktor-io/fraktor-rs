# Design: #206 redesign of license notices and header operations (Policy C + (a))

English | [日本語](./issue-206-license-policy.ja.md)

- **Target**: [Issue #206](https://github.com/fraktor-io/fraktor-rs/issues/206), [PR #215](https://github.com/fraktor-io/fraktor-rs/pull/215) (branch `j5ik2o/issue-206-license-notice`; pinned SHA for design review round 2 is `b6a4d69`, round 3 is `365d6da`).
- **Status**: **Revision incorporating findings from design review round 3 (changes requested) and owner decisions (rounds 2 and 3 on 2026-11-26, Premise 7). Awaiting re-review of the changes.** Responses to round 3 findings are in §10.
- **Stage B (applying `MIT OR Apache-2.0`) is deferred for now** (owner directive, 2026-11-26). The 55 candidate files remain on the `Apache-2.0` side (`保留` / held: no header applied, covered by crate-level `license = "Apache-2.0"`). Expanding to dual-licensing can be done later through the decisions file (Decision 6).
- **Files placed in this commit**: This design document, the origin classification table ([TSV](./issue-206-file-origin.tsv)), the classification scripts ([`classify_file_origin.py`](../../tools/license-headers/classify_file_origin.py) and `origin_*.py`), the human decisions file ([`issue-206-origin-decisions.tsv`](./issue-206-origin-decisions.tsv)), and the `MIT OR Apache-2.0` candidate list ([`issue-206-mit-candidates.md`](./issue-206-mit-candidates.md)). Root file replacements, header application, header tool updates, and skill updates happen after independent design review passes.
- **Measurement baseline**: Working tree with `main` (`f54008c`) merged. `crates/**/*.rs` contains 350 files. Compared with the previous revision (324 files), 26 files were added from #205 (`FrequencySketch`), #207, and #223 merged into `main`.
- **`MIT OR Apache-2.0` is not applied to any file yet.** Each of the 55 candidate files will be checked against upstream one by one by a reviewer who was not involved in implementation, and applied only after the owner reviews the results (§8.1 Stage B).
- **Related issue**: [Issue #218](https://github.com/fraktor-io/fraktor-rs/issues/218) (preserving upstream per-file copyright year ranges on ported files).

## Owner decisions (design premises)

1. **Notation is (a)**: Place root license files and `NOTICE`, and add a license header to each source file.
2. **License policy is C**: Code originally authored in this repository is licensed under `MIT OR Apache-2.0`; files derived from Apache Pekko are licensed under `Apache-2.0` only.
3. **`NOTICE` reproduces upstream verbatim**: Reproduce the full text (all 74 lines, unmodified) of Apache Pekko v2.0.0 (`git 9fbd2283b1cf701c90a1223bf621942c191db61f`) `NOTICE` without omitting any section.
4. **Prevent omissions in CI**: Integrate `--check` into CI so any PR adding a new file without `SPDX-License-Identifier` fails.
5. **Handling uncertain files**: Any file whose origin (Pekko-derived vs. original) is uncertain defaults to the safe side (Pekko-derived, `Apache-2.0`), is flagged for review, and is escalated to the owner.
6. **Only applying MIT is irreversible; when in doubt, default to `Apache-2.0`** (owner, 2026-11-26). This principle establishes the following rules:
   1. **Order**: Push Pekko-derived (`Apache-2.0`) changes first. Apply `MIT OR Apache-2.0` only to files that remain classified as original even after adding the H1 rules, and only after an independent reviewer verifies one by one against upstream that no file in Pekko 2.0.x matches their types, functions, or test structure. Push only after the owner reviews the resulting list (counts and per-file rationale) (§8.1).
   2. **Needs-review items (`要確認`)**: Keep all of them as `Apache-2.0` in bulk without reviewing them one by one. If a file is later confirmed to be original, verify it individually and expand its license then (§3.3, row 1 of the [decisions file](./issue-206-origin-decisions.tsv)).
   3. **`Cargo.toml`**: Keep `license = "Apache-2.0"`. Remove the unsubstantiated sentence from the previous revision claiming that a compound expression would confuse simple audit tools (§4.1).
   4. **Headers**: For Pekko-derived files, copy the upstream file-top ASF notice verbatim. Also copy any third-party copyright notices present in the upstream file verbatim (mandatory, for example "Copyright 2017 The Netty Project" from `DnsSettings`). Fix the copyright holder for original files to `Junichi Kato` (§3.1).
   5. **`--check` and decision storage**: Enforce `--check` across every row in the manifest and every newly added file (M1). Store human decisions in a separate file so regenerating the manifest never overwrites them (M2). Preserve upstream non-Apache licenses in their SPDX expression and list them in the `--check` allowlist (M3; however, for `fast_frequency_sketch.rs`, Decision 7.1 sets SPDX to `Apache-2.0` only). Add the standard Rust dual-license contribution clause to `README.md` (M4).
7. **Decisions after design review round 3** (owner, rounds 2 and 3 on 2026-11-26, including owner directives):
   1. **Set `fast_frequency_sketch.rs` SPDX to `Apache-2.0` only.** The Unlicense portion originates from hash-prospector (public domain, Unlicense), whereas Caffeine is Apache-2.0 (`Copyright 2015 Ben Manes`). Evidence: upstream `pekko/LICENSE` lines 272-299 (hash-prospector) and lines 303-305 (Caffeine), and the top of `FrequencySketch.scala`. Keep the hash-prospector notice in an inline comment and in `NOTICE` (§2.1, §2.4). Rationale: upstream Pekko itself uses this form, Unlicense has no notice requirement, and matching upstream avoids introducing a compound-expression rule where mistakes are easy. `Cargo.toml` stays `Apache-2.0` and does not conflict with Decision 6.3. The proposed `Apache-2.0 AND Unlicense` row in the decisions file was removed.
   2. **Close #218 only after the application PR (where upstream notices are actually copied) is merged.** Closing criteria: check C6 (§3.4.4) verifying copied notices is in place, and the 85 files whose upstream source file cannot be resolved are listed as "known exceptions" with reasons. Even those 85 files must at minimum carry the ASF notice (identifying them as Apache Pekko derivatives). For files where it is unknown whether the default notice (Akka-derived wording with `2009-2022`) actually matches upstream, record "year and copyright holder unverified" in the list (§1.3, §3.1).
   3. **The upstream source of `tools/syn-check` is the owner's own repository** (public `j5ik2o/fraktor-rs` under `lints/`), so proceed with MIT (§8.1 Stage B1).
   4. **Deciding "no Pekko counterpart" for each of the 55 MIT candidates is performed by a single run of Muse or Claude.** Pi only gathers evidence. Any uncertain file defaults to `Apache-2.0`.
   5. **Stage B is deferred for now** (owner, 2026-11-26). Do not expand the scope of licensing work.

---

## 1. Current measurements and scope of changes

### 1.1 Repository measurements (working tree with `main` `f54008c` merged)

Target files were counted with `git ls-files` (untracked files are excluded).

| Item | Measured value |
|:---|:---|
| Total `crates/**/*.rs` | 350 files (`crates/actor/bundle`: 297, `crates/actor-testkit/bundle`: 53) |
| Of which `crates/*/src/**/*.rs` (excluding `*_test.rs`) | 207 files (76 with `Mirrors \`org.apache.pekko...\``, 86 mentioning `Pekko`) |
| Of which existing port markers (`Ported from` / `Port of` / `Checked against Pekko`) | 52 files (all under `crates/*/tests/`: `fraktor-actor` 44, `fraktor-testkit` 8). The strict case-sensitive word-boundary definition yields the same 52 files |
| `crates/**/*.rs` origin breakdown (classification table, §3.3) | 295 Pekko-derived (116 flagged `要確認`), 55 original (`MIT OR Apache-2.0` candidates, unverified) |
| Existing `SPDX-License-Identifier` in `crates/**/*.rs` | 0 files |
| BOM / CRLF / shebang / generated files in `crates/**/*.rs` | 0 files each |
| `//!` inner doc comments in first 30 lines of `crates/**/*.rs` | 263 files |
| Ports whose upstream file header has third-party copyright notices | 39 files (Netty 15, Ben Manes 24, scala-library 5, hash-prospector 1; overlapping, §2.1) |
| Ports whose upstream file uses the standard ASF header (non-Akka form) | 11 files (§3.1) |
| `tools/syn-check/src/**/*.rs` | 33 files (0 mentions of Pekko / Akka / Lightbend, fully original) |
| `tools/syn-check/tests/**/*.rs` | 254 files (including 57 UI test fixtures with `#![...]`) |
| `license` field in `crates/*/Cargo.toml` | Unset in both (`publish = false`, `version = "0.0.0"`) |
| `package.json` declaration | `"private": true`, `"license": "Apache-2.0"` |
| `origin/main` commit authors (593 commits total) | `Junichi Kato <j5ik2o@gmail.com>` 561, `j5ik2o <j5ik2o@gmail.com>` 1, local automation identities 31 (`kinako (Muse)` 28, `manager` 3). All years are `2026` |
| Upstream `pekko/LICENSE` (`9fbd2283b1`) | 478 lines (lines 1-201: Apache-2.0 text, SHA-256 `c71d239d...`; lines 203-478: Pekko third-party appendix) |
| Upstream `pekko/NOTICE` (`9fbd2283b1`) | 74 lines (SHA-256 `8188a337ad167b8bb3a2b53868a061130aca0bcc8abff8fd717900cdb444e73e`), including scala-library and Netty sections |
| Repository visibility | `PUBLIC` (`gh repo view`). Pushing to a PR branch makes that revision publicly accessible |

Even with `publish = false`, a public GitHub repository constitutes distribution in Source form, so Apache License 2.0 Section 4(a)-(d) obligations apply in full.

### 1.2 Summary of planned changes (to implement after design review)

Stages refer to the sequence in §8.1. Stage A publishes `Apache-2.0` only; Stage B publishes `MIT OR Apache-2.0`.

| Target | Change | Stage |
|:---|:---|:---:|
| `LICENSE` (added in PR #215, not merged to `main`) | Delete (replace with `LICENSE-APACHE`) | A |
| `LICENSE-APACHE` (new) | Pure Apache License 2.0 text (201 lines, SHA-256 `c71d239d...`) | A |
| `NOTICE` (updated) | Short `fraktor-rs` preamble + verbatim 74-line upstream `pekko/NOTICE` (`9fbd2283b1`) + verbatim hash-prospector (lines 272-299) and Caffeine (lines 303-305) sections from `pekko/LICENSE` (Decision 7.1, §2.4) | A |
| `README.md` (updated) | Add License section. Stage A describes `Apache-2.0` only; Stage B adds dual-licensing and the contribution clause (M4, §2.5) | A, B |
| `crates/actor/bundle/Cargo.toml`, `crates/actor-testkit/bundle/Cargo.toml` | Add `license = "Apache-2.0"` (Decision 6.3) | A |
| `docs/design/issue-206-file-origin.tsv`, `issue-206-origin-decisions.tsv`, `tools/license-headers/classify_file_origin.py` and `origin_*.py` (placed in this design commit) | Classification table (433 rows), human decisions, and classification script. The header tool reads columns `走査範囲`, `付けるSPDX`, `原典ファイル`, and `第三者の表示` from this TSV (§3.4.2) | Done |
| `tools/license-headers/license_headers.py` and `_test.py` | Replace existing `apply_ported_headers.py` / `_test.py`. Implement per-kind header formatting (copying upstream notices, §3.1), structured block recognition (F1), strict marker matching (F2), marker-independent `--remove` (F4), `--check` for all manifest rows and new files (M1), external header allowlisting (M3), BOM/shebang/non-UTF-8/Unicode newline handling, and PBT | A |
| `crates/**/*.rs` (295 files with `付けるSPDX` = `Apache-2.0`) | Apply `Apache-2.0` headers with copied upstream notices (including the 116 `要確認` files, Decision 6.2) | A |
| `.github/workflows/ci.yml` | Add `License headers` (`--check --manifest`) to `jobs.check` and update the test filename in `python tests` | A |
| `LICENSE-MIT` (new) | Standard MIT License text (`Copyright (c) 2026 Junichi Kato`) | B |
| `crates/**/*.rs` (subset of 55 candidates passing verification and owner approval) | Apply `MIT OR Apache-2.0` headers; remaining files receive `Apache-2.0` | B |
| `tools/syn-check/Cargo.toml` | Add `license = "MIT OR Apache-2.0"` (after confirming the original `*-lint` source is original, L1) | B |
| `package.json` | Keep `"license": "Apache-2.0"` (§4.2) | - |

### 1.3 Out of scope and unchanged files

- **Upstream `pekko/`**: Read-only; never modify.
- **`tools/syn-check/tests/**/*.rs` (254 files)**: Contains UI test input fixtures sensitive to syntax, line numbers, and attribute placement; excluded from `--check` header enforcement.
- **`scripts/aislop-check-bootstrap.mjs`**: Unmodified copy of the `j5ik2o/ci` canonical script (SHA-256 pinned); do not edit.
- **83 rows in the manifest with `走査範囲 = other`** (62 docs, 14 ledger, 4 tools, 1 `.github`, 1 `.gitignore`, 1 `package.json`; all classified as Pekko-derived / `要確認`, assigned `Apache-2.0` by Decision 6.2): Do not add headers. However, `--check --manifest` still verifies that none of these 83 rows carry an SPDX header contradicting the manifest (M1, §3.4.4 C5). If verbatim excerpts are found, whether `NOTICE` suffices or per-file notices are needed will be tracked in a separate issue per owner decision.
- **Helper Python/JS scripts (`tools/**/*.py`, `ledger/**/*.py`) and `tools/syn-check/src/**/*.rs` (33 files)**: `--check` requires SPDX headers only on `crates/**/*.rs`. Expanding SPDX enforcement to `tools/syn-check/src/**/*.rs` only requires adding a target directory to the same tool and can be handled in a separate issue (`tools/syn-check/Cargo.toml` sets `license = "MIT OR Apache-2.0"` in Stage B).
- **Upstream copyright year ranges**: The previous revision hardcoded Lightbend years to `2009-2022`. Under Decision 6.4, the upstream file-top notice is copied verbatim (§3.1), preserving per-file year ranges (`2018-2022`, etc.) and Pekko-only files without a Lightbend line. Per Decision 7.2, [Issue #218](https://github.com/fraktor-io/fraktor-rs/issues/218) is closed only after the Stage A application PR is merged, with C6 (§3.4.4) verifying copied notices and a documented "known exceptions" list for the 85 unresolved files (§3.1). The design document alone does not close #218.
- **`<skills-dir>/fraktor-migration-intake/SKILL.md`**: Left unchanged during the design phase; §6 records the proposed addition to apply after design review passes and implementation lands.

---

## 2. Root files and README

### 2.1 `LICENSE-APACHE` and third-party notices

- **Contents**: The pure text of Apache License, Version 2.0 (lines 1-201 of `pekko/LICENSE`, SHA-256 `c71d239df91726fc519c6eb72d318ec65820627232b2f796219e87dcf35d0ab4`).
- **Response to previous review F9**: PR #215 (`cff1190`) copied all 478 lines of `pekko/LICENSE`, mixing in lines 203-478 (Pekko's third-party code appendix). Under Policy C, original code (`MIT OR Apache-2.0`) also references `LICENSE-APACHE`, so `LICENSE-APACHE` must contain only the standard 201-line Apache-2.0 text.

#### Third-party copyright notices (design review round 2 H2 and Decision 6.4)

The previous revision's statement that "only commons-io falls under the appendix" was incorrect. Upstream `actor/src/main/scala/org/apache/pekko/io/dns/DnsSettings.scala` carries Netty copyright and license notices on lines 15-28, and line 197 notes that `getDefaultNameServers` is based on Netty's `DefaultDnsServerAddressStreamProvider.java`. `fraktor-rs` ported that logic into `system_host_dns_configuration.rs`. Merging `main` also brought in `FrequencySketch` (Ben Manes's Caffeine, hash-prospector, and scala-library's `MurmurHash3`).

Apache-2.0 Section 4(c) requires retaining copyright and attribution notices from copied upstream sources. We handle this in three ways:

1. **Copy upstream file-top notices verbatim into the header** (§3.1). Any third-party notices at the top of an upstream file are copied automatically. The classification script determines targets and records them in the `第三者の表示` column of the TSV using three rules that err on the side of over-inclusion (retaining an extra notice is harmless):
   - Scan all upstream files in Pekko v2.0.0 for file-top `Copyright` lines other than ASF and Lightbend. In v2.0.0 this finds `DnsSettings.scala` (Netty 2017), `SWARUtil.scala` (Netty 2024), `FrequencySketch.scala` (Ben Manes 2015), `Helpers.scala` (Scala, EPFL and Lightbend), `ORSet.scala` (Basho), and 3 Aeron files (Real Logic).
   - If a `fraktor-rs` file lists that file in `原典ファイル`, or its body references that type name by prefix (`DnsSettingsValues` counts as `DnsSettings`), copy the notice. For `Helpers.scala`, only `Requiring` comes from scala-library, so match on that name.
   - Any notice copied by a module root (`frequency_sketch.rs`) is also copied to its submodules (`frequency_sketch/counter_bits.rs`, etc., whose bodies do not name the upstream file).
2. **Capture third-party origins absent from upstream file headers**: Files whose body references `scala.util.hashing.MurmurHash3` or `MurmurHash3.<method>` receive the scala-library notice (same text as `Helpers.scala` lines 18-25, matching Pekko's `LICENSE` appendix and `NOTICE` scala-library section). Files referencing `hash-prospector` carry the upstream `FrequencySketch.scala` lines 334-336 notice as an inline body comment (not in the header, Decision 7.1).
3. **`NOTICE` (Section 4(d))**: Upstream `pekko/NOTICE` already contains the scala-library and Netty sections, and we reproduce it verbatim.

Measured on the working tree (`main` `f54008c` merged, 295 Pekko-derived files), 39 files receive third-party notices (paths relative to `crates/actor/bundle/`, all inside `fraktor-actor`):

- **Copyright 2015 Ben Manes. All Rights Reserved. (`FrequencySketch.scala`)** (24 files): `src/kernel/frequency_sketch.rs`, `src/kernel/frequency_sketch/bits.rs`, `src/kernel/frequency_sketch/bits_test.rs`, `src/kernel/frequency_sketch/counter_bits.rs`, `src/kernel/frequency_sketch/counter_matrix.rs`, `src/kernel/frequency_sketch/fast_frequency_sketch.rs`, `src/kernel/frequency_sketch/fast_frequency_sketch_settings.rs`, `src/kernel/frequency_sketch/fast_frequency_sketch_test.rs`, `src/kernel/frequency_sketch/frequency_sketch_error.rs`, `src/kernel/frequency_sketch/frequency_sketch_hasher.rs`, `src/kernel/frequency_sketch/frequency_sketch_settings.rs`, `src/kernel/frequency_sketch/frequency_sketch_value.rs`, `src/kernel/frequency_sketch/frequency_sketch_value_test.rs`, `src/kernel/frequency_sketch/hasher_seal.rs`, `src/kernel/frequency_sketch/murmur3.rs`, `src/kernel/frequency_sketch/reset_size.rs`, `src/kernel/frequency_sketch/sketch_depth.rs`, `src/kernel/frequency_sketch/sketch_width.rs`, `src/kernel/frequency_sketch/string_hash_code.rs`, `src/kernel/frequency_sketch/string_hasher.rs`, `src/kernel/frequency_sketch/string_hasher_test.rs`, `tests/frequency_sketch_allocation_test.rs`, `tests/frequency_sketch_property_test.rs`, `tests/frequency_sketch_spec.rs`.
- **Copyright 2017 The Netty Project (`DnsSettings.scala`)** (15 files): `src/adaptor/system_host_dns_configuration.rs`, `src/adaptor/system_host_dns_configuration_test.rs`, `src/kernel/io/dns/dns_settings.rs`, `src/kernel/io/dns/dns_settings_config.rs`, `src/kernel/io/dns/dns_settings_config_test.rs`, `src/kernel/io/dns/dns_settings_error.rs`, `src/kernel/io/dns/dns_settings_test.rs`, `src/kernel/io/dns/dns_settings_values.rs`, `src/kernel/io/dns/dns_settings_values_test.rs`, `src/kernel/io/dns/host_dns_configuration.rs`, `src/kernel/io/dns/nameserver_address_error.rs`, `src/kernel/io/dns/nameservers_setting.rs`, `src/kernel/io/dns/ndots_setting.rs`, `tests/dns_settings_spec.rs`, `tests/nameserver_address_parser_spec.rs`.
- **Scala (`scala-library`): Copyright EPFL and Lightbend, Inc.** (5 files): `src/kernel/frequency_sketch/frequency_sketch_value.rs`, `src/kernel/frequency_sketch/murmur3.rs`, `src/kernel/frequency_sketch/string_hasher.rs`, `src/kernel/frequency_sketch/string_hasher_test.rs`, `tests/frequency_sketch_property_test.rs`.
- **hash-prospector: public domain (Unlicense)** (1 file): `src/kernel/frequency_sketch/fast_frequency_sketch.rs`.

#### Upstream files under another license (M3, Decision 7.1)

- **Keep `fast_frequency_sketch.rs` as `Apache-2.0` only** (Decision 7.1). The Unlicense portion comes from hash-prospector (public domain, Unlicense), while Caffeine (`Copyright 2015 Ben Manes`) is Apache-2.0. The previous revision had the reasons swapped.
  - **Verification against upstream for hash-prospector code**: Present. Upstream `FrequencySketch.scala` `FastFrequencySketch.rehash` (lines 337-342, immediately preceded by the hash-prospector notice on lines 334-336) performs three steps: `x = ((x >>> 15) ^ x) * 0xD168AAAD`, `x = ((x >>> 15) ^ x) * 0xAF723597`, and `(x >>> 15) ^ x`. In `fraktor-rs`, `fast_frequency_sketch.rs` `rehash` (lines 131-136) implements the same three steps with the same shift (15) and constants (`0xD168_AAAD`, `0xAF72_3597`), replacing unsigned right shift with `(x as u32) >> 15` and `*` with `wrapping_mul`. Lines 128-130 also carry the comment "A low-bias hash function found by Hash Function Prospector (https://github.com/skeeto/hash-prospector, public domain)". No other file under `crates/` mentions these constants or hash-prospector (`git grep`). `frequency_sketch_value.rs` `rehash` uses scala-library's `MurmurHash3`, not hash-prospector.
  - **Header**: Copy all three upstream file-top notices verbatim (ASF notice, `Copyright (C) 2021-2022 Lightbend Inc.`, and Ben Manes's copyright and Apache-2.0 text) (§3.1). SPDX is `Apache-2.0`.
  - **Inline body comment**: During Stage A application, update lines 128-130 to match the exact 3-line upstream comment from lines 334-336 (including the `UNLICENSE` URL). Pekko itself satisfies this notice through the inline comment and `LICENSE` appendix without adding an SPDX tag.
  - **`NOTICE`**: Reproduce the hash-prospector section (lines 272-299) and Caffeine section (lines 303-305) from upstream `pekko/LICENSE` verbatim (§2.4). Because this repository's `LICENSE-APACHE` omits the appendix, these sections live in `NOTICE`.
- scala-library, Netty, and Caffeine are all Apache-2.0, so SPDX stays `Apache-2.0` and only the notices are copied.
- When porting future third-party code listed from line 203 onward in `pekko/LICENSE` (such as Vyukov's queue under Simplified BSD), copy the upstream notices in that PR. The owner decides at that time whether to add the third-party license to SPDX (`Apache-2.0 AND <id>`, grammar in §3.3) and whether to update `Cargo.toml` `license` (Decision 6.3 keeps `Apache-2.0`) (§6).

### 2.2 `LICENSE-MIT`

- **When to add**: Stage B (§8.1). Do not add in Stage A, because committing `LICENSE-MIT` publishes an MIT grant.
- **Copyright holder**: Fixed to `Junichi Kato` (Decision 6.4).
- **Evidence from commit history**: `git shortlog -sne origin/main` shows `Junichi Kato <j5ik2o@gmail.com>` (561), `j5ik2o <j5ik2o@gmail.com>` (1), and local automation identities (31: `kinako (Muse) <kinako@muse.local>` 28, `manager <manager@local>` 3). All commit years are `2026`. The individual identity is consistently `Junichi Kato`.
- **Text (standard MIT License)**:

```text
MIT License

Copyright (c) 2026 Junichi Kato

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

### 2.3 Existing `LICENSE` (delete)

- **Decision**: Delete the single root `LICENSE` added in PR #215 (`cff1190`). Replace it with `LICENSE-APACHE` in Stage A and add `LICENSE-MIT` in Stage B.
- **Rationale**:
  1. Policy C is not a single license ("original is `MIT OR Apache-2.0`, Pekko-derived is `Apache-2.0`"). Leaving a single `LICENSE` creates ambiguity about whether the entire repository is Apache-2.0 only and how it relates to `LICENSE-APACHE`.
  2. Standard Rust ecosystem convention for repositories containing MIT / Apache-2.0 dual-licensed code is to place `LICENSE-APACHE` and `LICENSE-MIT` side by side without a single `LICENSE`.
  3. The existing `LICENSE` is not merged into `main`. However, it has already been pushed to a PR branch, so that revision is already public (see below).
- **Point of irreversibility (design review round 2 H1, previous review F3)**: The repository is PUBLIC. **A license grant becomes irreversible when pushed to any branch of the public repository, not when merged to `main`.** Anyone can fetch a revision pushed to a PR branch before merge. Under Apache-2.0 Section 2 (perpetual, irrevocable) and the MIT License, the grant on that published revision cannot be revoked. Deleting files later does not revoke the grant on copies already obtained.
  - Although an `Apache-2.0` grant is also irrevocable, Policy C releases every file under at least `Apache-2.0`. Therefore, the only newly irreversible step is adding `MIT OR Apache-2.0` (Decision 6). That is why Stage A is pushed first and Stage B waits until verification and owner approval complete.

### 2.4 `NOTICE`

- Per Apache License 2.0 Section 4(d) and the owner decision, start with a brief preamble stating that `fraktor-rs` is a derivative of Apache Pekko along with the pinned upstream version and commit SHA, followed by a divider and the **complete, byte-for-byte unmodified 74-line text** of upstream `pekko/NOTICE` (v2.0.0, git `9fbd2283b1cf701c90a1223bf621942c191db61f`).
- Remove the note from PR #215 listing "omitted sections (MurmurHash, etc.)".
- **Append two sections from the upstream `pekko/LICENSE` appendix** (Decision 7.1): the hash-prospector section (lines 272-299, including the full Unlicense text) and the Caffeine section (lines 303-305). Place them verbatim after a second divider following the upstream `NOTICE` text. Because `fast_frequency_sketch.rs` uses `Apache-2.0` only as its SPDX identifier, its third-party attribution is preserved here and in the inline body comment (§2.1).
- **Crates with original code only (#4168)**: The `NOTICE` of a library crate is a copy of the root `NOTICE`, except in a crate that holds no code derived from Apache Pekko. There it is the first paragraph of the root `NOTICE` alone, which names the project and its copyright holders. `ORIGINAL_NOTICE_CRATES` in `scripts/check_crate_packaging.py` lists these crates, and the script requires a row in [original-apache.tsv](original-apache.tsv) for each of their Rust files.
- Structure:

```text
fraktor-rs

This product is a Rust port of parts of Apache Pekko
(https://pekko.apache.org/) and contains source code derived from it.

The following is the complete, unmodified NOTICE file from Apache Pekko v2.0.0
(git 9fbd2283b1cf701c90a1223bf621942c191db61f), reproduced pursuant to Section
4(d) of the Apache License, Version 2.0.

========================================================================

<verbatim 74 lines of pekko/NOTICE (9fbd2283b1cf701c90a1223bf621942c191db61f)>

========================================================================

The following sections are reproduced unmodified from the LICENSE file of
Apache Pekko v2.0.0 (lines 272-299 and 303-305).

<verbatim lines 272-299 of pekko/LICENSE (hash-prospector)>

<verbatim lines 303-305 of pekko/LICENSE (Caffeine)>
```

(Tests or checks should verify that the slice between the blank line after the first `========...` and the blank line before the second divider matches the SHA-256 `8188a337...` of upstream `pekko/NOTICE`, and that the two sections after the second divider match the corresponding lines of upstream `pekko/LICENSE`.)

### 2.5 License section in `README.md`

Add a license section to the current `README.md` (currently 1 line). Stage A documents only `Apache-2.0`; Stage B replaces it with the dual-license explanation and contribution clause. Writing "original code is also available under MIT" in Stage A would publish an MIT grant prematurely.

#### Stage A (publishing `Apache-2.0` only)

```markdown
## License / ライセンス

Files derived from or ported from Apache Pekko (and Akka) are licensed under
[Apache-2.0](./LICENSE-APACHE). See [NOTICE](./NOTICE) for the required upstream
attribution notices. Each source file states its license in the
`SPDX-License-Identifier` header at the top of the file.

Apache Pekko（および Akka）に由来・移植したファイルは `Apache-2.0` です（[LICENSE-APACHE](./LICENSE-APACHE) と [NOTICE](./NOTICE) を参照してください）。各ファイルのライセンスは、ファイル先頭の `SPDX-License-Identifier` ヘッダーで確認できます。
```

#### Stage B replacement (publishing `MIT OR Apache-2.0`)

M4 (design review round 2): Include the standard Rust dual-license contribution clause. Without it, Apache-2.0 Section 5 causes external contributions to arrive under `Apache-2.0` only, invalidating `MIT OR Apache-2.0` on modified original files.

```markdown
## License / ライセンス

This repository uses two licenses depending on the origin of each file:

- **Original code authored in this repository**: dual-licensed under either
  [MIT](./LICENSE-MIT) or [Apache-2.0](./LICENSE-APACHE) (`MIT OR Apache-2.0`),
  at your option.
- **Files derived from or ported from Apache Pekko (and Akka)**: licensed solely
  under [Apache-2.0](./LICENSE-APACHE). See [NOTICE](./NOTICE) for the required
  upstream attribution notices.

You can tell which license applies to any individual source file from the
`SPDX-License-Identifier` header at the top of the file.

Crates that include Apache Pekko-derived code (`fraktor-actor`, `fraktor-testkit`)
declare `Apache-2.0` as their crate-level license in `Cargo.toml`, even though
some files in them are original and carry `MIT OR Apache-2.0`.

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
Contributions to files that carry `SPDX-License-Identifier: Apache-2.0` are
licensed under Apache-2.0 only.

---

このリポジトリのライセンスはファイルの由来によって分かれています。

- **このリポジトリで独自に書いたファイル**：`MIT OR Apache-2.0`（[LICENSE-MIT](./LICENSE-MIT) または [LICENSE-APACHE](./LICENSE-APACHE) のいずれかを選択できます）。
- **Apache Pekko（および Akka）に由来・移植したファイル**：`Apache-2.0` のみ（[LICENSE-APACHE](./LICENSE-APACHE) および [NOTICE](./NOTICE) を参照してください）。

各ファイルがどちらに該当するかは、ファイル先頭の `SPDX-License-Identifier` ヘッダーで確認できます。

貢献について：特に断らない限り、このリポジトリへ取り込むために意図して提出された貢献（Apache-2.0 の定義による）は、追加の条件なしに上の二重ライセンスで提供されたものとします。`SPDX-License-Identifier: Apache-2.0` のファイルへの貢献は `Apache-2.0` だけで提供されたものとします。
```

---

## 3. File headers and tool updates

### 3.1 Per-file top headers

#### Kind 1: Pekko-derived files (`kind = pekko`, `Apache-2.0`)

Satisfies Apache License 2.0 Section 4(b) (prominent notice of modification) and Section 4(c) (retaining upstream copyright and attribution notices). Under Decision 6.4, **copy the upstream file-top notices verbatim without rewording**. The previous revision paraphrased the ASF notice and hardcoded Lightbend years to `2009-2022` (design review round 2 L5).

Header layout:

```text
// SPDX-License-Identifier: <SPDX from `付けるSPDX`, usually Apache-2.0>
//
// <comments before the `package` statement in the upstream file, each line prefixed with "// ", blank lines as "//">
// <any block from subsequent upstream files not yet emitted>
// <third-party notices not in the upstream file header (scala-library, §2.1 item 2)>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.
```

- **Source of notices**: The `原典ファイル` column of the TSV (`;` delimited, strongest evidence first), read from Pekko v2.0.0 (`9fbd2283b1`) git history. See "Resolving upstream source files" in §3.3.
- **Formatting rules**: Strip only the leading ` * ` from each line inside `/* ... */` blocks, leaving the rest of each line (including indentation) untouched. Separate blocks with a single `//` line. Copy `//` line comments verbatim (such as `//The 'Requiring' class ...` in `Helpers.scala`). Deduplicate identical blocks.
- **Two upstream notice forms** (both copied verbatim):
  - Akka-derived form (2,706 upstream files; 199 ported files): `Licensed to the Apache Software Foundation (ASF) under one or more` / `license agreements; and to You under the Apache License, version 2.0:` ... `This file is part of the Apache Pekko project, which was derived from Akka.`, plus per-file `Copyright (C) <years> Lightbend Inc.` (11 variants, including `2009-2022` in 106 files, `2018-2022` in 32 files, and `2021-2022` in 18 files).
  - Standard ASF form (files newly authored in Pekko; 11 ported files): 14 lines starting with `... under one or more contributor license agreements. See the NOTICE file distributed with this work ...`, with no Lightbend line. The previous uniform header would have misattributed these 11 files as "derived from Akka" with a Lightbend line. Affected files (relative to `crates/actor/bundle/`): `src/adaptor/random_id_generator.rs` (`IdGenerator.scala`), `src/kernel/io/dns/id_generator.rs` (`IdGenerator.scala`), `src/kernel/io/dns/id_generator_policy.rs` (`IdGenerator.scala`), `tests/abstract_fsm_with_stash_actor_test.rs` (`AbstractFSMWithStashActorTest.java`), `tests/address_spec.rs` (`AddressSpec.scala`), `tests/byte_string_builder_scala213_plus_spec.rs` (`ByteStringBuilderScala213PlusSpec.scala`), `tests/byte_string_builder_spec.rs` (`ByteStringBuilderSpec.scala`), `tests/byte_string_input_stream_spec.rs` (`ByteStringInputStreamSpec.scala`), `tests/domain_name_spec.rs` (`DomainNameSpec.scala`), `tests/id_generator_spec.rs` (`IdGeneratorSpec.scala`), `tests/unsynchronized_byte_array_input_stream_spec.rs` (`UnsynchronizedByteArrayInputStreamSpec.scala`).
- **Unresolved upstream source files** (85 of 295 Pekko-derived files, of which 76 are `要確認`): Use the Akka-derived ASF notice and `Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>` matching upstream `NOTICE`. The tool prints the count and paths. When an upstream file is later identified, fill in `原典ファイル` and reapply (reapplication is idempotent via §3.4.3 block recognition).
  - **Known exceptions list for #218** (Decision 7.2): Record these 85 files with reasons in the Stage A application PR. Columns: path, evidence kind (`根拠の種類`), reason the upstream file could not be resolved (`要確認の理由` from the TSV, or "strong evidence exists, but does not resolve to an upstream file" for the 9 non-`要確認` files), and year/copyright holder status ("unverified" for all 85 files because their upstream source file was not checked). Every one of the 85 files still carries the ASF notice identifying it as an Apache Pekko derivative.
- **Line length**: The longest copied line is 78 characters (81 characters including `// `), within `rustfmt.toml`'s `comment_width = 100`, so `wrap_comments` will not wrap it. If any copied line exceeds 100 characters, the tool refuses to apply (wrapping would alter the verbatim notice and break block recognition).
- **Header height**: 15 to 30 lines (median 15 lines) plus 1 separating blank line.
- Change `See LICENSE and NOTICE` from PR #215 to `See LICENSE-APACHE and NOTICE`. Uncertain (`要確認`) files also use Kind 1.

Example 1: upstream file `actor/src/main/scala/org/apache/pekko/actor/Actor.scala` (Akka-derived form).

```rust
// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.
```

Example 2: upstream file `DnsSettings.scala` (`dns_settings.rs`, etc., including Netty's notice verbatim).

```rust
// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.
```

For files whose `原典ファイル` does not list `DnsSettings.scala` but whose body references `DnsSettings...` (such as `dns_settings_spec.rs`), append the Netty block from `DnsSettings.scala` to the file's own upstream notice (§2.1 item 1).

#### Kind 1a. Verified original files under Apache-2.0 (#14)

Use `--apply --kind original-apache <path>` only for a reviewed original Rust file.
The header is the line `// SPDX-License-Identifier: Apache-2.0` alone, or the project header, which
names the holders of the root `NOTICE` file. A blank line follows either form.

```rust
// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
```

The recorded SHA-256 covers the header, so it also selects the form. The command prepends that form
to a file without a header, or leaves an exact match unchanged. It replaces a Pekko notice only
under the conditions below.
A Pekko or Lightbend header on a listed file is an `origin-conflict`.

Record each path once in [original-apache.tsv](original-apache.tsv). Reviewers trace its first
commit through renames, compare the implementation with the pinned upstream tree, and verify
that it contains no third-party material. Record both full commit IDs, the history and comparison,
`none` for third-party attribution, and SHA-256 of the complete file including its header.
Repeat this review after edits. Keep existing notices whenever the origin is uncertain.

Both check modes require matching evidence for this form. Missing evidence, duplicate entries,
conflicting decisions or a digest mismatch block this classification. So does a manifest row, unless
its verdict is `自分で書いた` and its license `Apache-2.0` (owner decision, #4168).
The historical manifest stays unchanged. For new Rust files, the changed-origin gate rejects either form when the file requires a third-party notice. A file with Pekko evidence also requires the notices of its module root. A part without evidence of its own requires them only when the root has a port marker or a `Mirrors` line, and a unit test without evidence never does.

A file that got the default Pekko notice by mistake may change to this kind (owner decision, #3532).
The changed-origin gate allows that only when the ledger has matching evidence for the new bytes, the
manifest of the base commit has no row for the file or one with the verdict `自分で書いた` and the license
`Apache-2.0`, the notice in the base commit names no copyright holder but Lightbend, and the file has no
Pekko evidence at all. This holds for the default notice of §3.1 and for one of other years (#4168). The
classifier of §3.3 judges the body in the base commit and the new one, each with the module root and
`ledger/nodes.yaml` of the same tree. A part of a module whose root has a port marker or a `Mirrors` line
counts as derived. A guess, such as the word `upstream` or an equal name, keeps the notice too. Neither
matching evidence in `original-apache.tsv` nor a self-authored manifest row replaces this check.

Every other notice stays, because `--source` copied it from a named upstream file. A file with a Pekko
row keeps its notice, also when the evidence of the row is weak. If such a row is wrong, take the case
to the owner. Once a file has the project header, the gate
reports `original-header-lost` when a change removes it or puts a Pekko header in its place.

#### Lightbend notices: evidence and ASF-only upstream files (#4168)

- **No Lightbend notice without explicit evidence.** Three things count: text in the file that names
  Pekko, a row for the file in `ledger/nodes.yaml`, and a module root with a port marker or a `Mirrors`
  line. Words such as `upstream`, `the original` or `corresponding to`, and a file or type with the name of an upstream
  one, are guesses and do not count. `--apply --kind pekko` without `--source` refuses a file without
  such evidence (`origin-unproven`); it does not read the ledger. The changed-origin gate
  reports `unproven-notice` when a change adds a Lightbend notice to such a file. It does not look at
  files that had the notice in the base commit. A guess still keeps an existing notice, as the rules
  above and below say.
- **Spelling.** A line that names Lightbend or Typesafe counts as a Lightbend notice, whatever its case,
  punctuation, copyright sign or years. A line that names another holder too is never removed.
  `Copyright EPFL and Lightbend, Inc.` is the notice of the Scala library, a third party for Pekko.
- **ASF-only upstream files.** Some upstream files carry the ASF notice alone. `--apply --kind pekko
  --source <upstream-path>` replaces a Lightbend notice by theirs. The tool and the gate allow this only
  when the body names its upstream files by path or by `org.apache.pekko` name, none of them carries a Lightbend copyright in the pinned
  Pekko tree, the new notice is theirs, and no other notice is lost. Otherwise the tool reports
  `notice-conflict` and the gate `notice-lost`. The gate judges the version in the base commit as well,
  at its old path and with the module root, `ledger/nodes.yaml` and origin manifest of that commit, so
  editing one of these in the same change hides nothing. An upstream file under `原典ファイル` in the
  manifest row counts too, but can only refuse. A version that names no upstream file counts as coming from every one with
  the name of the file, of a public type in it, or of a `Type.method` in its comments, whatever else its
  comments say, and from those of its ported module root, so a part of a Lightbend port takes the notice of an ASF-only file only after an owner decision. For a file with a manifest row, update `原典ファイル`
  and `表示のハッシュ` of that row in the same change.
- **Provenance stays as long as the notice.** The gate judges each change by its own base commit. So it
  also reports `provenance-lost` when a file keeps a Lightbend notice and a change weakens what ties the
  file to Pekko. Otherwise one pull request could remove the evidence and the next one the notice. A file
  may not go from explicit evidence to a guess or to nothing. It may not lose its last guess, or its last
  manifest row that reserves it, either. If it led to an upstream file with a Lightbend copyright, it has
  to lead to one after the change too. Evidence may move, for example from the ledger into the body. The
  gate also looks at files that the change does not touch, when it changes their row in `ledger/nodes.yaml`
  or in the origin manifest, or changes or removes their module root. To fix a report, name the upstream
  file in the body. If the evidence was wrong, take the case to the owner. This includes a file whose citation has to point from an upstream file with a
  Lightbend copyright to an ASF-only one. The gate does not recognize a file that one change deletes and a
  later one adds again, or that a change moves and rewrites so far that Git sees no rename.
- Both replacements read `ledger/nodes.yaml` and the Pekko checkout: run the tool with
  `uv run --with pyyaml` and `--pekko <checkout>`.
- **Where the rules live.** The Python scripts collect the facts, and `xtask license-origin` gives the
  verdict. Its rules are `check_domain::license_origin`, proven in `tools/lean/tooling/LicenseOrigin.lean`.
  Without a verdict the scripts fail; they have no rules of their own to fall back to.

When regenerating the origin manifest, the classifier validates the evidence ledger as policy data.
Its upstream comparisons do not create a source attribution row.

#### Kind 2: Original files (`kind = original`, `MIT OR Apache-2.0`, applied in Stage B)

```rust
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Copyright (c) 2026 Junichi Kato
//
// Licensed under either of Apache License, Version 2.0 or MIT license
// at your option. See LICENSE-APACHE and LICENSE-MIT at the repository root.
```

- 6 lines (plus 1 separating blank line, adding 7 lines to a non-empty file). Max line length is 77 characters, within `comment_width = 100`.
- **Copyright holder is fixed to `Junichi Kato`** (Decision 6.4). Do not change this line when external contributors submit changes; external contributions are covered by the README contribution clause (M4, §2.5).
- **Year**: The year the file was first published (design review round 2 L6). `--apply --kind original` writes the current year (`date +%Y`). The initial bulk application uses `2026` everywhere. Header recognition (§3.4.3) is year-independent.

### 3.2 Classification inputs: separating manifest and in-file SPDX responsibilities

To decide whether existing and new files are classified via a manifest or in-file markers, we adopt a two-stage split: **initial bulk application uses the classification manifest, while daily operations and CI `--check` use the file-top SPDX header plus marker contradiction detection**.

| Option | Pros | Cons | Decision |
|:---|:---|:---|:---:|
| (1) Always treat a single manifest as the sole source of truth | Lists every file in one place | Every PR adding a new file edits the same manifest, causing constant merge conflicts in parallel development | Rejected |
| (2) Always rely solely on existing in-file markers | No manifest needed | 207 implementation files lack uniform markers; string search alone causes false negatives and false positives | Rejected |
| (3) **Manifest for initial application; in-file SPDX plus marker contradiction detection for operations and CI** | Bulk-applies 350 existing files from evidence-backed manifest and human decisions; new PRs only add SPDX to their own files without merge conflicts; CI mechanically catches `MIT OR Apache-2.0` on files with port markers | Two input paths (initial apply vs. daily operations), though both close under the same tool and check rules | **Adopted** |

- **Why "marker present + `MIT OR Apache-2.0`" fails while "no marker + `Apache-2.0`" is allowed**:
  - Many Pekko-derived implementation files lack test-style `Ported from Pekko` markers, and uncertain files default to `Apache-2.0`, so "no marker + `Apache-2.0`" is a valid state.
  - Conversely, putting `MIT OR Apache-2.0` on a file with a port marker or `Mirrors \`org.apache.pekko.` grants an unauthorized MIT license on Pekko-derived code (irreversible once pushed), so CI must fail it.
- **Coverage of CI `--check --manifest` (design review round 2 M1, Decision 6.5)**: In the previous revision, daily `--check` only checked strong evidence (C3) and did not stop someone from relabeling files matched only by signals 5-9 as original. In this revision, CI runs `--check --manifest`, verifying the SPDX of all 433 manifest rows against `付けるSPDX` (C5, §3.4.4). Reclassifying an existing file requires diffs in both the decisions file and the TSV. PRs adding new files do not edit the TSV, avoiding Option (1)'s merge conflicts.
- **Expressions containing `MIT` can only come from a row in the decisions file** (design review round 3 H1, M1, M2): New files are absent from the TSV, so they may only carry `Apache-2.0`. Because decision rows only accept paths present in the TSV, applying `MIT OR Apache-2.0` (or an external expression) requires regenerating the TSV and adding a decision row. The previous revision let authors pick the kind for new files and relied on "code review to catch mistakes", which is insufficient because human PR review is not a mandatory gate in this repository. License expansion happens later via the decisions file (Decision 6).

### 3.3 Origin classification table (counts, rules, needs-review items, human decisions)

The classification table is generated mechanically. Evidence for each file is recorded per row in the TSV so a human can inspect and override it. Human decisions live in a separate file and are overlaid at the end of the script (M2).

- Classification table: [`docs/design/issue-206-file-origin.tsv`](./issue-206-file-origin.tsv) (433 rows + header, 12 columns)
- Human decisions: [`docs/design/issue-206-origin-decisions.tsv`](./issue-206-origin-decisions.tsv) (5 columns; see "Human decisions" below)
- Classification scripts: [`tools/license-headers/classify_file_origin.py`](../../tools/license-headers/classify_file_origin.py) (entry point and output), `origin_evidence.py` (body signals), `origin_pekko.py` (upstream index and notices), `origin_decisions.py` (human decisions). Tests live in `classify_file_origin_test.py` (does not require upstream git).
- Regeneration command: `PEKKO_REPO=<path-to-pekko-v2.0.0-git-repo> uv run --with pyyaml python3 tools/license-headers/classify_file_origin.py` (default output is the TSV above). Rerunning this revision on the working tree produces byte-for-byte identical output. Target files come from `git ls-files` (L7), with no directory-name exclusions under `crates/`. Licensing workflow files (`LICENSE*`, `NOTICE`, this document, the TSV, the decisions file, the candidate list, and `tools/license-headers/`) are excluded from scanning so regenerating the TSV never adds self-references.
- Upstream source is Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`). Passing `--pekko-tree` specifies a dedicated checkout directory pinned to that commit. Extraction writes `.pekko-commit` and reuses the directory only if the marker matches the pinned commit; any other revision or unmarked non-empty directory causes the script to stop without modifying it. Temporary extraction directories used when `--pekko-tree` is omitted are cleaned up even on exception.
- In `根拠の中身`, never write moved legacy IDs from the ledger baseline (`docs/baseline/v2.0.0-port-targets.tsv`); replace them with `<moved-id>` (`<移動前の id>`). Leaving legacy IDs causes CI's `relocate_nodes.py check` to fail with a stale-ID error (this affects rows citing the baseline table itself).

TSV columns:

| Column | Contents |
|:---|:---|
| `path` | Repository-relative path |
| `判定` | Mechanical classification: `Pekko 由来` (Pekko-derived) or `自分で書いた` (original) |
| `根拠の種類`, `根拠の中身` | Matched signal and matching line |
| `要確認`, `要確認の理由` | Flag and reason for weak-signal matches (see below) |
| `走査範囲` | `crates` (all files) or `other` (matched files only) |
| `付けるSPDX` | Final SPDX after overlaying human decisions: `Apache-2.0`, `MIT OR Apache-2.0`, an external expression from the decisions file (M3), or `保留` (held) |
| `決定の出典` | Either `判定` (unchanged mechanical result) or the decision file row (for example `issue-206-origin-decisions.tsv:2（オーナー 2026-11-26）`) |
| `原典ファイル` | Upstream files from which notices are copied (`;` delimited, strongest first, §3.1) |
| `第三者の表示` | Third-party notices to copy into the header (§2.1) |
| `表示のハッシュ` | SHA-256 of the copied upstream and third-party notice block (excluding the SPDX line, the immediately following `//`, and the fixed 5-line trailer) (C6, §3.4.4) |

#### Count breakdown (working tree with `main` `f54008c` merged)

| Scope (`走査範囲`) | Total | Pekko-derived | Of which `要確認` | Original |
|:---|--:|--:|--:|--:|
| `crates/**/*.rs` (all files classified) | 350 | 295 | 116 | 55 |
| Outside `crates/` (docs, ledger, tools, `.github`, root; matched only) | 83 | 83 | 83 | 0 |
| **Total** | **433** | **378** | **199** | **55** |

Delta from the previous revision (`b6a4d69`, 324 + 80 rows):

| Change | Count |
|:---|--:|
| Moved from original to `要確認` among the previous 324 files due to H1 rules | 6 (the exact 6 files flagged by design review round 2; the other 318 are unchanged) |
| Added `crates/**/*.rs` after merging `main` | 26 (25 Pekko-derived, of which 15 `要確認`; 1 original) |
| Added non-`crates/` rows after merging `main` | 3 (all `要確認`) |
| Total `要確認` | 175 -> 199 (+6, +15, +3) |
| Original | 60 -> 55 (-6, +1) |

**`付けるSPDX`** (after overlaying human decisions; headers are applied only to `crates/**/*.rs`):

| `付けるSPDX` | `crates` | Outside `crates` | Breakdown |
|:---|--:|--:|:---|
| `Apache-2.0` | 295 | 83 | 179 non-`要確認` Pekko-derived + 116 `要確認` (bulk decision, row 2 of decisions file). The 83 non-`crates` rows receive no headers |
| `保留` (held) | 55 | 0 | Original candidates. **No header applied until verification and owner approval complete** ([candidate list](./issue-206-mit-candidates.md)) |
| `MIT OR Apache-2.0` | 0 | 0 | Only granted via per-file decision rows (see below) |
| Total | 350 | 83 | |

By crate (`crates/**/*.rs`):

| Crate | Total | Pekko-derived | Of which `要確認` | Non-`要確認` Pekko-derived | Original |
|:---|--:|--:|--:|--:|--:|
| `crates/actor/bundle` | 297 | 250 | 103 | 147 | 47 |
| `crates/actor-testkit/bundle` | 53 | 45 | 13 | 32 | 8 |
| Total | 350 | 295 | 116 | 179 | 55 |

By file category under `crates/` (`tests/` = integration tests, `*_test.rs` = unit tests under `src`, `src` implementation = all other files):

| Category | Pekko-derived (non-`要確認`) | Pekko-derived (`要確認`) | Original |
|:---|--:|--:|--:|
| `crates/*/tests/*.rs` | 52 | 23 | 4 |
| `crates/*/src/**/*_test.rs` | 1 | 37 | 26 |
| `crates/*/src/**` (implementation) | 126 | 56 | 25 |

#### Breakdown by evidence kind (`根拠の種類`)

| Evidence kind | `crates` | Outside `crates` | Total | `要確認` |
|:---|--:|--:|--:|--:|
| Port marker (`移植マーカー`) | 52 | 0 | 52 | 0 |
| `Mirrors` | 124 | 1 | 125 | 2 |
| Upstream path (`原典パス`) | 6 | 52 | 58 | 54 |
| `Mirrors` (no explicit upstream) | 13 | 0 | 13 | 13 |
| Upstream mention (no explicit Pekko) | 27 | 3 | 30 | 30 |
| Same upstream filename (`原典同名`) | 28 | 0 | 28 | 28 |
| Same upstream type name (`原典同名（型名）`) | 3 | 0 | 3 | 3 |
| Pekko mention (`Pekko言及`) | 33 | 27 | 60 | 60 |
| Same upstream type name, case-insensitive (H1 rule 1) | 1 | 0 | 1 | 1 |
| Upstream type and method (`Type.method`) (H1 rule 2) | 4 | 0 | 4 | 4 |
| Upstream correspondence / port wording (H1 rule 3) | 2 | 0 | 2 | 2 |
| Third-party code mention (rule 4) | 2 | 0 | 2 | 2 |
| None (original) | 55 | 0 | 55 | 0 |

#### Classification rules

Nine signals are evaluated top to bottom; the first match is recorded as evidence for each file:

1. **Port marker (`移植マーカー`)**: `Ported from Pekko` / `Port of Pekko` / `Checked against Pekko` in the first 20 lines. The current script uses the same definition as `apply_ported_headers.py` (case-insensitive, no word boundaries) over the body stripped of headers applied by that script. The strict definition yields the same 52 files. The F2 fix is applied to the script alongside the header tool update (last row of §7.4).
2. **`Ported from` / `Port of`**: Counts as upstream correspondence only when the matching line mentions Pekko (avoiding ports from older Rust tools).
3. **`Mirrors`**: Declarations such as `Mirrors org.apache.pekko.X`, accepted only when the file mentions Pekko somewhere.
4. **Upstream path (`原典パス`)**: Paths matching `org.apache.pekko.X` or `org/apache/pekko/...`.
5. **Ledger**: `rust.test_file` entries in `ledger/nodes.yaml` (including `retired`, 53 entries, all present in the table).
6. **Same upstream filename / type name**: Filename (without extension) or declared public type name matches an upstream file or type name.
7. **Pekko mention**: The word `Pekko` appears in a comment line (`.rs`) or body text.
8. **Upstream mention without naming Pekko**: Mentions `the original` or `upstream` without explicitly stating Pekko.
9. **H1 rules and rule 4** (`crates/` only, applied to files matching none of signals 1-8):
   1. Case-insensitive type-name match (for example `AddressFromUriString` vs. upstream `AddressFromURIString`), restricted to names of length >= 9, <= 6 upstream declarations, and located under `/main/` (same constraints as signal 6).
   2. Scala-style `Type.camelMethod` in comments where `Type` is an upstream type name (case-insensitive). Rust `Type.snake_case` does not match at `\b`, avoiding Rust methods.
   3. Phrases `corresponding to`, `the ported`, and `original \`X\``. To catch line-wrapped wording (`as in the` followed by `// original:` on the next line), contiguous comment lines are joined before searching, and signal 8 terms are also checked on the joined text.
   4. **Rule 4 (added in this revision)**: References to third-party code used by Pekko (`scala.util.hashing.MurmurHash3`, `MurmurHash3.<method>`, `hash-prospector`). Without this rule, `murmur3.rs` (which copies scala-library's `MurmurHash3` algorithm) remained classified as original and entered the MIT candidate list.

Running rule 9's four checks on the previous revision's 60 original files catches the exact 6 files raised in review (`address_from_uri_string.rs`, `executor_value_test.rs`, `restart_limit_zero_no_clock.rs`, `manual_scheduler_test.rs`, `test_actors_props.rs`, `test_time_contract.rs`) and nothing else. Among files merged from `main`, it catches `murmur3.rs`, `string_hasher_test.rs` (rule 4), and `sketch_depth.rs` (line-wrapped `the original`). `status_ask_future.rs` (an API port of `askWithStatus`, considered uncertain by review) has no string clue and is verified via the candidate list.

Classification is binary ("undetermined" is not used):

- **Pekko-derived (`Pekko 由来`)**: Matches any of signals 1-5, or matches only signals 6-9 (defaulted to Pekko-derived as uncertain).
- **Original (`自分で書いた`)**: Matches none of the signals. Because **this does not prove the file was written without consulting upstream**, it does not receive `MIT OR Apache-2.0` automatically (Decision 6.1).

**Needs-review (`要確認`)** marks Pekko-derived files not established by strong evidence (signals 1-4) alone. Under `crates/`, this covers 113 files matched only by signals 5-9 plus 3 integration tests that have strong evidence but are absent from ledger `test_file` (116 total). Outside `crates/`, verbatim copying cannot be decided mechanically, so all 83 matched rows are marked `要確認`.

#### Breakdown of the 199 `要確認` rows by reason

| Reason (`要確認の理由`) | Total | `crates` | Outside `crates` |
|:---|--:|--:|--:|
| Doc/tool: cites upstream path or description (verbatim copy unverified) | 53 | 0 | 53 |
| Mentions Pekko, but no explicit upstream correspondence (design reference vs. copy unverified) | 33 | 33 | 0 |
| Doc/tool: mentions `Pekko` only (low likelihood of verbatim copy) | 30 | 0 | 30 |
| No Pekko mention in file; only shares filename with upstream | 28 | 28 | 0 |
| Mentions `original` / `upstream` without stating Pekko | 27 | 27 | 0 |
| States correspondence to `original` without stating Pekko | 13 | 13 | 0 |
| Comment cites upstream type and method as `Type.method` (H1 rule 2) | 4 | 4 | 0 |
| No Pekko mention in file, but declared public type shares name with upstream | 3 | 3 | 0 |
| Has port evidence but missing from ledger `test_file` (integration tests only) | 3 | 3 | 0 |
| Matches `corresponding to`, `the ported`, `original \`X\``, or line-wrapped `the original` (H1 rule 3) | 2 | 2 | 0 |
| References third-party code used by Pekko (scala-library, hash-prospector) (rule 4) | 2 | 2 | 0 |
| Declared public type matches upstream type case-insensitively (H1 rule 1) | 1 | 1 | 0 |
| **Total** | **199** | **116** | **83** |

Every `要確認` path and evidence line is listed in rows where the `要確認` column of the TSV is non-empty:

```bash
awk -F'\t' 'NR > 1 && $5 == "要確認" {print $7 "\t" $6 "\t" $1}' docs/design/issue-206-file-origin.tsv | LC_ALL=C sort
```

#### Human decisions (M2)

Human decisions are stored in [`issue-206-origin-decisions.tsv`](./issue-206-origin-decisions.tsv) so regenerating the TSV never erases them.

Regeneration never removes or replaces upstream attribution via mechanical reclassification (#1220, #1232 owner ruling B, 2026-12-06). Any row previously marked `Pekko 由来` inherits that classification even if mechanical classification outputs `自分で書いた`; reverting to `自分で書いた` requires a human edit after confirming original authorship. For files that already carry a header with notices, `表示のハッシュ` is computed from that header and `原典ファイル` and `第三者の表示` are kept from the previous row. If no previous row exists, mechanical output is used only when it produces the same notice block; otherwise `原典ファイル` is left empty (never substituting a different upstream file with a colliding hash). `--apply --manifest` does not rewrite files that already carry a header with the same SPDX expression and notice hash. TSV regeneration is performed only when humans update the table (such as resolving held decisions), never per PR (#1416). For a newly added file, if mechanical classification requires a third-party notice that is missing from the header, `check_changed_origins.py` fails with `notice-missing <path>`. Because that indicates missing attribution, regeneration must not strip the notice to pass; a human resolves it either by copying the upstream third-party block into the header and regenerating (recomputing the hash from the header) or by escalating to the owner to decide the manifest/decision handling. The script overlays human decisions after mechanical classification and writes the result into `付けるSPDX` and `決定の出典`, enforcing the principle that "only humans decide exclusions and suppressions".

- Columns: `対象`, `決定`, `決めた人`, `日付`, `理由` (all 5 required). `日付` must be a valid `YYYY-MM-DD` calendar date. Lines starting with `#` are ignored (used for proposals). Proposal lines must leave `決めた人` blank so uncommenting `#` cannot accidentally activate a decision (non-empty fails; design review round 3 L1(c)).
- `対象`: Either a repository-relative path or `@要確認` (all `要確認` rows).
- `決定`: The SPDX expression to assign, **restricted to 3 exact grammatical forms** (design review round 3 M2): `Apache-2.0`, `MIT OR Apache-2.0`, or `Apache-2.0 AND <id>`, where `<id>` is drawn from a fixed allowlist (`BSD-2-Clause`, `BSD-3-Clause`, `CC0-1.0`, `Unlicense`; `EXTERNAL_IDS` in `origin_decisions.py`). Any spelling, whitespace, casing, parenthesis, or ordering deviation stops with a line number (for example `Apache-2.0 OR MIT`, `MIT`, `mit or apache-2.0`, `(MIT OR Apache-2.0)`, `GPL-3.0-only`). Expanding the allowlist is a design change.
- **Any expression containing `MIT` is treated as MIT regardless of spelling or order** (`mentions_mit`), enforcing strong-evidence protection, C3, and the new-file rule (§3.2).
- Overlay precedence: The bulk `@要確認` decision is applied first, then per-file decisions override it. Rows with no decision default to `Apache-2.0` if non-`要確認` Pekko-derived, and `保留` (held) otherwise.
- Inputs that halt the script (without writing): wrong header, missing columns, path absent from the table, duplicate path decision, duplicate `@要確認` decision, `@要確認` set to anything other than `Apache-2.0`, any `MIT`-containing expression on a row with strong evidence (port marker, Pekko-referencing `Ported from`, `Mirrors`, upstream path), unknown `@` target, expression outside the 3 forms, invalid date format, or a `#` proposal line with a non-empty `決めた人`.

Current active decision:

| Row | Target (`対象`) | Decision (`決定`) | Decider (`決めた人`) | Summary |
|:---|:---|:---|:---|:---|
| 2 | `@要確認` | `Apache-2.0` | Owner (2026-11-26) | Decision 6.2: keep all `要確認` rows as `Apache-2.0` in bulk without individual review |

The proposed `Apache-2.0 AND Unlicense` lines for `fast_frequency_sketch.rs` (rows 3-4 in the previous revision) were removed per Decision 7.1.

**Procedure to expand to `MIT OR Apache-2.0`** (after candidate verification or if a `要確認` file is later confirmed original): Add a per-file row recording the verification rationale, regenerate the TSV, and apply using Stage B (§8.1). Expanding from `Apache-2.0` to `MIT OR Apache-2.0` can be done later by the copyright holder (adding a grant).

**Narrowing in reverse**: Narrowing from `MIT OR Apache-2.0` to `Apache-2.0` does not revoke grants on already-published revisions. However, **an MIT label mistakenly placed on a Pekko-derived file is not a valid grant in the first place** (the owner can only grant MIT on code they authored). Correcting a Pekko-derived file back to `Apache-2.0` is therefore both meaningful and obligatory (design review round 2 H1).

#### Resolving upstream source files (sources for copied notices)

For Pekko-derived rows under `crates/`, `原典ファイル` is collected in the following priority order (keeping only files that exist in upstream):

1. Upstream paths cited in the body (such as `actor-tests/src/test/scala/.../EventStreamSpec.scala` on the line after a port marker)
2. Ledger IDs (upstream paths)
3. Type files referenced by `org.apache.pekko.<pkg>.<Type>` (checking `Mirrors` lines first, filtered by package directory)
4. Unqualified `` `Type` `` / `` `Type.member` `` on `Mirrors` lines (for names with <= 6 upstream declarations)
5. Files referenced by the classification evidence (same filename, type name, `Type.method`)

Out of 295 Pekko-derived files, 210 resolve to upstream files and 85 do not (76 of which are `要確認`; these use the default notice in §3.1). Among the 210 resolved files, 191 map to 1 upstream file, 18 map to 2-5 files, and 1 (`executor_value.rs`) maps to 11 files.

#### Known limitations

- Classification is file-level and does not track which hunks were copied. Pekko-derived files also contain Rust-specific rewrites; determining exact boundaries per file requires human review (tracked in a separate issue).
- Same upstream filename (signal 6) is weak and misses ports whose filenames differ (`status_ask_future.rs` is one example). That is why files classified as original stay `保留` until verified.
- The 55 original files are simply those that matched no signal, not a proof that they were written without consulting upstream.

### 3.4 Tool specification (`tools/license-headers/license_headers.py`)

Because the previous `tools/license-headers/apply_ported_headers.py` (and `_test.py`) only supported ported files, rename and replace it with **`tools/license-headers/license_headers.py`** (and `license_headers_test.py`) to support Policy C's two header kinds (not merged to `main`, so no breaking change). Implement using only the Python standard library.

#### 3.4.1 Scan targets

- Determine the target set via **`git ls-files`** (design review round 2 L7). Local runs and CI inspect the exact same file set, excluding untracked files. Because it does not walk the filesystem, subdirectories named `pekko` or `target` under `crates/` are never silently skipped.
- SPDX enforcement (C1-C4) covers all tracked `crates/**/*.rs` files.
- Manifest verification (C5) covers all 433 TSV rows (350 `crates`, 83 `other`).

#### 3.4.2 CLI modes

`--manifest` reads the 12-column TSV from §3.3. The tool uses `path`, `走査範囲`, `付けるSPDX`, `原典ファイル`, `第三者の表示`, and `表示のハッシュ`, ignoring `判定` and `要確認` (the post-decision result is in `付けるSPDX`). Modes that copy upstream notices read upstream git via `--pekko` (defaulting to `PEKKO_REPO`).

| Mode | Behavior | Exit code |
|:---|:---|:---|
| Default (no args, dry-run) | Summarizes header states (`apache`, `dual`, `external`, `missing`, `invalid`, `conflict`) across all `crates/**/*.rs`. Writes nothing | 0 |
| `--apply --manifest <path.tsv>` | Writes only rows with `走査範囲 = crates`. Applies Kind 1 (copied upstream notice, §3.1) for `Apache-2.0` or external expressions, Kind 2 for `MIT OR Apache-2.0`, and skips `保留`. Pre-validates all files first (§7.1 I6: `crates` row set equals tracked files, no duplicates, known `付けるSPDX` values, valid UTF-8, no kind conflict or unknown SPDX, all `原典ファイル` readable in upstream git, all copied lines <= 100 chars) and writes only if every check passes | 0 on success / 1 on validation failure (0 files written) |
| `--apply --kind {pekko\|original\|original-apache} <path...>` | Idempotently applies the requested header to specific files (such as newly ported or original files). `pekko` accepts one or more `--source <upstream-path>` flags to copy notices (falling back to §3.1 default notice if omitted, and then only for a file with Pekko evidence, #4168). Refuses without modifying if another kind or unknown SPDX is present, if `SPDX-License-Identifier:` appears in the body, if `original` is requested on a file with a C3 marker, or if `original` is requested without a `MIT OR Apache-2.0` row in the decisions file (§3.2; see Kind 1a for verified originals) (L3) | 0 on success / 1 on error |
| `--remove` | Removes tool-managed license header blocks from all `crates/**/*.rs` (F4). For Kind 1a, validates the evidence and headed file digest before removing only the SPDX line and separator. Skips external headers allowed by the decisions file (M3) and lists their paths. Halts with an error on unrecognized SPDX blocks to prevent accidental deletion (fail-first pre-validation) | 0 on success / 1 on error |
| `--check` | Runs C1-C4 on all `crates/**/*.rs` (lightweight check without manifest) | 0 if all pass / 1 on violation |
| `--list` (composable with any mode) | Prints per-file status. For `--apply` and `--remove`, reports status on the **post-write content** (legacy `apply_ported_headers.py` reported pre-write content, flagged by CodeRabbit on PR #215; legacy tool is deleted in step 2) | - |
| `--check --manifest <path.tsv>` (**used in CI**, M1) | Runs C1-C4 plus C5 (manifest check) and C6 (copied notices) across all 433 TSV rows and all new `crates/**/*.rs` files not in the TSV. Uses `origin_decisions.manifest_errors` for the upstream-free part of C5 (§3.4.4). `保留` rows pass only when they have no SPDX (counted as `held`). Prints violation kind, path, and fix hint | 0 if all pass / 1 on violation |

#### 3.4.3 Structured header block recognition without exact-byte matching (fixing F1)

The previous implementation relied on exact byte prefix matching (`text.startswith(insertion)`), so any year update (`2022-2026` -> `2022-2027`), per-file `Copyright` line change for [Issue #218](https://github.com/fraktor-io/fraktor-rs/issues/218), or accidental blank-line deletion (previous review E6) broke `--remove` and caused `--apply` to insert a duplicate SPDX header.

To fix this, header parsing uses **prefix separation + structured block recognition**:

1. **Strict newline splitting**: Do not use `str.splitlines()` (which splits on U+2028, U+2029, and U+0085). Split only on `\r\n` and `\n`.
2. **Prefix separation (BOM and shebang)**:
   - If the file begins with a UTF-8 BOM (`\ufeff`), separate it as `bom` (always preserved at byte 0 on output).
   - If line 1 immediately after any BOM starts with `#!` and the first non-whitespace character after `#!` is not `[`, separate that line (including its trailing newline) as `shebang`. This matches `rustc`'s rule (design review round 2 L3; the previous revision only checked `#!/`; 0 files in `crates/`).
     - Reject a single-line `#!/...` with no trailing newline as an error, because synthesizing a newline would break round-trip equality.
3. **License header block scan (immediately after prefix)**:
   - If the first line does not match `^// SPDX-License-Identifier:\s*(.+?)\s*$`: **no header (`NONE`)**.
   - Otherwise, scan downward while lines are plain line comments (`^//($|[^/!].*)`). Stop immediately at `///` (outer doc), `//!` (inner doc), a blank line, or any non-comment line.
   - **Closing anchor termination (fixing E6)**: As soon as a trimmed line matches a known closing anchor, **close the block immediately**:
     - Pekko-derived anchor: `// This file has been modified from the Apache Pekko original.`
     - Original anchor: `// at your option. See LICENSE-APACHE and LICENSE-MIT at the repository root.`
     - **Keep anchor wording fixed** (design review round 2 L2). Changing even one word turns existing blocks into `UNRECOGNIZED` and halts `--remove` tree-wide via I6 fail-first. If anchor wording must change, retain the old anchor in the known-anchors list and add tests for reapplying over old anchors.
     - Copied upstream lines (§3.1) always begin with `// `, so they never trigger `///` or `//!` termination.
     - Even if someone accidentally deletes the blank line after the header so `// Ported from Pekko...` touches it, scanning stops at the anchor line and **never strips existing attribution comments**.
     - Year updates, per-file copyright lines, or `See LICENSE and NOTICE` (old) vs. `See LICENSE-APACHE and NOTICE` (new) inside the block are still recognized as the same header block.
   - **Consuming the separating blank line**: If the line immediately after the closing anchor is blank (`\r\n` or `\n` only), include **exactly 1 blank line** in the header span as the separator inserted at apply time (preserving any additional leading blank lines for exact round-trip). If non-blank body text follows directly (empty-file apply or E6 missing blank line), consume 0 blank lines.
   - **External header (`EXTERNAL`, M3)**: A block starting with an SPDX expression allowed for that path by the decisions file. `--apply` leaves it untouched, `--remove` skips and lists it, and `--check` accepts it if it matches the allowed expression.
   - **Unrecognized or malformed SPDX block (`UNRECOGNIZED`)**: Starts with `// SPDX-License-Identifier:` but ends without reaching a known closing anchor (hand-written or truncated header). `--apply` halts to avoid duplication, `--remove` halts to avoid deleting body lines, and `--check` fails as invalid format.
4. **Insertion blank-line rule (empty-file round-trip guarantee)**:
   - If the remaining body `rest` after prefix removal is empty (`rest == ""`), emit `prefix + header + newline` (no trailing blank line).
   - If `rest != ""`, emit `prefix + header + newline + newline + rest` (1 separating blank line).
   - This guarantees byte-exact `remove(apply(x, k)) == x` for empty files, blank-only files, leading blank lines, missing trailing newlines, CRLF, BOM, and shebangs.

#### 3.4.4 `--check` validation rules (C1-C6)

Runs C1-C4 on every `crates/**/*.rs` file, plus C5 and C6 when `--manifest` is passed:

- **C1 (required SPDX, allowed expression, no duplicates)**:
  - A structured header block exists and is not `UNRECOGNIZED`.
  - The SPDX expression matches one of the 3 grammatical forms (§3.3) verbatim (design review round 3 M2; forms like `Apache-2.0 OR MIT` fail with `spdx-grammar`). Expressions other than `Apache-2.0` pass only if allowed for that exact path in the decisions file (C5); allowances are scoped per `(path, expression)` pair.
  - No second `SPDX-License-Identifier:` appears in the stripped body (duplicate header detection).
  - Non-empty bodies are preceded by 1 separating blank line (catches E6 missing blank line).
- **C2 (per-kind required elements)**:
  - `Apache-2.0` and external expressions: block contains `Licensed to the Apache Software Foundation (ASF)` (opening phrase of both upstream ASF forms), `LICENSE-APACHE`, `NOTICE`, and the closing anchor (`This file has been modified from the Apache Pekko original.`).
  - `MIT OR Apache-2.0`: block contains `Copyright`, `LICENSE-APACHE`, `LICENSE-MIT`, and the original closing anchor.
- **C3 (port marker contradiction detection, F2)**:
  - Fails as a misclassification if the stripped body's **first 20 lines** match case-sensitive word-boundary regex `\b(Ported from|Port of|Checked against) Pekko\b`, or **anywhere in the body** (any line) matches rustdoc ``Mirrors `org\.apache\.pekko\.``, while SPDX contains `MIT` (`mentions_mit`, regardless of spelling). The previous revision left the `Mirrors` window unspecified (design review round 2 M1); limiting it to 20 lines missed 15 files that only carry `Mirrors` after line 20 (both in the previous 264 and current 295 Pekko-derived files), so `Mirrors` scans the full file. C3 protects 128 of the 295 Pekko-derived files.
  - The converse (no marker + `Apache-2.0`) is valid (implementation files and uncertain files defaulted to the safe side).
  - C3 alone cannot block relabeling the remaining 167 files (including all 116 `要確認` files) to `MIT OR Apache-2.0`; C5 closes that gap.
- **C4 (file integrity)**:
  - Valid UTF-8 (non-UTF-8 prints an explicit error with path and exits 1 without a traceback).
  - Not a destructive boundary input such as a single-line shebang without newline.
- **C5 (manifest verification, M1, design review round 3 H1, M1, M2)**: The upstream-free portion lives in `origin_decisions.manifest_errors` (tested in `classify_file_origin_test.py` `ManifestCheck`) and is imported by `license_headers.py`.
  - **Detect manual TSV tampering**: Recomputes `付けるSPDX` and `決定の出典` from the TSV's `判定`, `根拠の種類`, `要確認` columns and the decisions file (`apply_decisions` is a pure function, requiring no upstream checkout in CI). Any mismatch fails with `manifest-tampered`.
  - **Rows present in the TSV**: File SPDX must match recomputed `付けるSPDX` (`manifest-mismatch`). `保留` rows must carry no SPDX (`held-has-spdx`). Rows with `走査範囲 = other` (no header applied) must either carry no SPDX line or match `付けるSPDX`.
  - **Expressions containing `MIT` are allowed only when the decisions file has a row for that path** (`mit-without-decision`), enforcing I9 on files too.
  - **New files absent from the TSV**: Only `Apache-2.0` is allowed (`new-file-not-apache`, §3.2). `crates/**/*.rs` must also pass C1-C4. New files outside `crates/` do not require SPDX, but if they contain one it must obey the same rule.
  - A TSV path missing from the working tree (deleted/moved) fails (`manifest-missing-file`) and prompts TSV regeneration.
  - **Row deletion**: Deleting an existing file's row from the TSV makes it appear as a new file, where only `Apache-2.0` is permitted, so deleting a row cannot smuggle MIT (tested by prototypes M-c and M-j). Note: the TSV is a record of held items and human decisions rather than a per-PR regenerated full inventory (#1416), so missing or moved rows alone do not fail; per-PR attribution preservation is checked on changed `.rs` files against the base revision by `check_changed_origins.py` ([issue-1416-origin-check.md](./issue-1416-origin-check.md)).
- **C6 (copied notices, design review round 3 M3, Decision 7.2)**: Upstream-free check run by `--check --manifest` on `Apache-2.0` and external-expression files.
  - For each label in `第三者の表示` copied from an upstream file header (labels ending in `（<source>.scala）` or `（<source>.java）`, such as `Copyright 2017 The Netty Project（DnsSettings.scala）`), the text before `（` (`Copyright 2017 The Netty Project`) must appear inside the header block. For notices kept as inline comments (`hash-prospector: public domain（Unlicense）`), a comment containing `hash-prospector` must appear in the file. Missing notices fail with `notice-missing <path> <label>`.
  - Lightbend line and entire copied block: In step 2 (tool update), the classification script adds column `表示のハッシュ` (SHA-256 of the copied notice lines). C6 verifies that the header slice excluding the top 2 lines (`// SPDX-License-Identifier: ...` and `//`) and fixed 5-line trailer (`//`, `// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE`, `// at the repository root.`, `//`, `// This file has been modified from the Apache Pekko original.`) hashes to that column. Modifying a year, deleting a block, or adding a line fails with `notice-mismatch <path> expected=<hash> actual=<hash>`.
  - Test plan (`license_headers_test.py`): Using input matching `dns_settings.rs`, verify (1) passes immediately after apply, (2) deleting the Netty block fails with `notice-missing`, (3) changing Lightbend years `2018-2022` -> `2018-2023` fails with `notice-mismatch`, (4) placing the Netty line in the body outside the header does not pass, (5) removing the ASF notice on an unresolved file (default notice) fails, and (6) removing the hash-prospector comment from input matching `fast_frequency_sketch.rs` fails.

### 3.5 Responses to all 10 findings from previous design review (`pr215-design-review.md`)

Responses to round 2 findings are in §9.

| # | Severity | Finding summary | Resolution in this design | Disposition |
|:---|:---|:---|:---|:---|
| F1 | Medium | Relied on exact byte match; year updates, #218, or blank-line deletion (E6) broke `--remove` and caused duplicate headers | Replaced with structured block recognition (`// SPDX-License-Identifier:` + closing anchor) in §3.4.3. Safely handles old versions, year edits, #218 per-file Copyright lines, and missing blank lines without duplication | Fix |
| F2 | Medium | `re.IGNORECASE` without word boundaries falsely matched `Imported from Pekko`, etc. | Removed `re.IGNORECASE` and switched to `\b(Ported from\|Port of\|Checked against) Pekko\b`. Added negative tests (`Imported from Pekko`, `Support of Pekko`, `UNSUPPORTED FROM PEKKO`) and moved classification authority to manifest + SPDX | Fix |
| F3 | Medium | Claimed deleting `LICENSE` was reversible even though license grants are irrevocable | Documented in §2.3 and §8.2 that published grants are irrevocable (Apache-2.0 §2, perpetual MIT), separating reversible operations (headers, tools, pre-push) from irreversible grants. Round 2 H1 further clarified that irreversibility occurs at push time (§2.3, §8.2) | Fix |
| F4 | Low-Med | Editing a marker after apply orphaned the header from `--remove` and `--check` | `--remove` and `--check` scan all `crates/**/*.rs` header blocks regardless of markers, catching missing, malformed, duplicate, and conflicting SPDX | Fix |
| F5 | Low | Design lacked sections on invariants, PBT, Quint necessity, adversarial inputs, and impact | Added standalone §7 covering invariants (I1-I6, now I1-I9), PBT properties (P1-P6 and exclusion set), Quint rationale, adversarial inputs, and impact analysis | Fix |
| F6 | Low | Stated "removes only applied headers" even though `--remove` also removes hand-written headers | Clarified in §3.4.2, §7.1 I1, and §8.2 that `--remove` removes any recognized tool-managed header block regardless of author, and added precondition `not has_header(x)` to I1 | Fix |
| F7 | Low | BOM broke compilation; non-UTF-8 crashed with traceback | §3.4.3 separates BOM and inserts/restores headers immediately after BOM (compilable and round-trip). Non-UTF-8 prints path-scoped error and exits 1 with 0 writes | Fix |
| F8 | Low | Surviving mutants (line-21 boundary, strict blank-line check, lookalike headers) | Added tests for (1) line-21 marker outside C3 window, (2) byte-exact apply output, (3) unknown/malformed/legacy/missing-blank-line headers, and (4) F1/F2/F4 regressions | Fix |
| F9 | Low | Insufficient explanation of `LICENSE` containing `pekko/LICENSE` third-party appendix (lines 203-478) | §2.1 restricts `LICENSE-APACHE` to the pure 201-line Apache-2.0 text and documents handling of Pekko's third-party appendix (`commons-io`, PR #205 `FrequencySketch`, etc.) | Fix |
| F10 | Low | Applying headers shifts line numbers cited in `docs/goals/issue-105-status-reply.md`, etc. | Verified 14 references (`issue-105-status-reply.md`: 13, `issue-96-supervisor-tree.md`: 1). They are historical compiler output and completion snapshots outside `check-refs`, so leave them unmodified (§7.5) | Won't fix (keep as historical log) |

---

## 4. SPDX expressions in `Cargo.toml` and `package.json`

### 4.1 Crate `license` expression for mixed Pekko-derived crates: `Apache-2.0` vs. `Apache-2.0 AND (MIT OR Apache-2.0)`

For crates containing both Pekko-derived files (`Apache-2.0` only) and original files (`MIT OR Apache-2.0`), namely `fraktor-actor` and `fraktor-testkit`, the effective crate-level license is the conjunction:

\[
\text{Apache-2.0} \land (\text{MIT} \lor \text{Apache-2.0})
\]

Comparing candidates:

| Candidate | SPDX 2.1 valid | Logical accuracy | Assessment |
|:---|:---:|:---:|:---|
| `MIT OR Apache-2.0` | Valid | **Wrong (forbidden)** | Falsely claims the whole crate can be used under MIT alone despite containing Pekko-derived code |
| `MIT AND Apache-2.0` | Valid | **Inaccurate (over-restrictive)** | Original files are `MIT OR Apache-2.0`, so users choosing `Apache-2.0` do not need to include MIT terms; forcing both is wrong |
| `Apache-2.0 AND (MIT OR Apache-2.0)` | Valid | Correct (redundant) | Syntactically and logically valid; equivalent to `Apache-2.0` by absorption. Some crates write per-component expressions (for example `unicode-ident`'s `(MIT OR Apache-2.0) AND Unicode-3.0`), preserving MIT metadata for SBOM tools like `cargo-about` or `cargo-deny`. Not chosen purely for readability, not because it is invalid (design review round 2 L1; removed the unsubstantiated "confuses simple audit tools" claim) |
| **`Apache-2.0`** (**Adopted**) | **Valid** | **Strictly equivalent and minimal** | By the absorption law \(A \land (B \lor A) \equiv A\), mathematically and legally identical to `Apache-2.0 AND (MIT OR Apache-2.0)`. States crate-level obligations (`Apache-2.0` + `NOTICE`) in the simplest, unambiguous form |

**Conclusion**: Crates containing Pekko-derived files adopt **`license = "Apache-2.0"`** (Decision 6.3).

- **Independent of how `要確認` is resolved**: `license = "Apache-2.0"` holds as long as a crate contains at least 1 `Apache-2.0`-only file. Even before resolving `要確認`, strong-evidence Pekko-derived files account for 147 files in `fraktor-actor` and 32 in `fraktor-testkit` (§3.3). Even if the owner marked every `要確認` file as original, the crate `Cargo.toml` expression would not change.
- **Representing mixed original files**: `fraktor-actor` has 47 original candidates and `fraktor-testkit` has 8 (before Stage B verification), but crate-level `license` states obligations for the distributed crate as a whole, so it remains `Apache-2.0`. Individual file SPDX headers are authoritative for `MIT OR Apache-2.0` availability.
- **Improving visibility of mixed licensing**: To make clear that standalone original files may be used under `MIT OR Apache-2.0`, document it in (1) a comment directly above `license` in each `Cargo.toml`, (2) the `README.md` License section, and (3) each file's `SPDX-License-Identifier` header.
- **Do not use `license-file`**: Cargo recommends specifying only `license` when a standard SPDX expression suffices.
- **Future third-party code**: If future non-Apache-2.0 third-party code (such as Simplified BSD) is ported into a crate, the owner will decide at that time whether to update the file SPDX (for example `Apache-2.0 AND BSD-2-Clause`) and crate `Cargo.toml` `license` (Decision 6.3 keeps `Apache-2.0`, §2.1).

### 4.2 Manifest configuration summary

| Manifest | Current `license` | New `license` | Rationale |
|:---|:---|:---|:---|
| `Cargo.toml` (root virtual workspace) | None (no `[package]`) | Unchanged | Crates differ (mixed Pekko-derived vs. fully original), so each package `Cargo.toml` declares its own |
| `crates/actor/bundle/Cargo.toml` | Unset | `"Apache-2.0"` | §3.3 shows 250 Pekko-derived (including 103 `要確認`) + 47 original candidates out of 297 files. By absorption, `Apache-2.0 AND (MIT OR Apache-2.0) == Apache-2.0`. Comment above notes original files are `MIT OR Apache-2.0` |
| `crates/actor-testkit/bundle/Cargo.toml` | Unset | `"Apache-2.0"` | 45 Pekko-derived (including 13 `要確認`) + 8 original candidates out of 53 files. Same rationale |
| `tools/syn-check/Cargo.toml` | Unset | `"MIT OR Apache-2.0"` | All 33 files are fully original (0 Pekko-derived). Set in Stage B (after confirming legacy `*-lint` origin, L1) |
| `package.json` | `"Apache-2.0"` | `"Apache-2.0"` (unchanged) | `private: true` (not published to npm; CI `aislop` runner only). Matches effective repository-wide `Apache-2.0` |

### 4.3 Dependency crate licenses

This section records crate dependencies and their licenses. Dependencies added in #234 Stage 0 ([Issue #248](https://github.com/fraktor-io/fraktor-rs/issues/248), enabling `no_std` builds for `fraktor-actor` kernel) are recorded here ahead of the Stage 0 PR (proposed in [`issue-234-multithread-executor.md`](./issue-234-multithread-executor.md) §7.4).

| Crate | Version | Stage / Issue | License | Usage |
|:---|:---|:---|:---|:---|
| `portable-atomic` | 1.15.0 (finalized in Stage 0) | Stage 0 | Apache-2.0 OR MIT | Kernel atomic operations (C1) |
| `portable-atomic-util` | 0.2.8 (finalized in Stage 0) | Stage 0 | Apache-2.0 OR MIT | `Arc` on targets without CAS (C3) |
| `critical-section` | 1.2.0 | Stage 0 | MIT OR Apache-2.0 | Transitive dependency pulled in via `portable-atomic`'s `critical-section` feature; provides critical-section fallback for atomics on non-CAS targets (C1) |
| `hdrhistogram` | 7.6.0 | #183 | MIT/Apache-2.0 | Metric value distribution recording in `fraktor-testkit`; Rust port of Gil Tene's HdrHistogram matching upstream Java recording, count, min, max, and percentile semantics (`default-features = false`) |
| `libc` | 0.2.191 | #183 | MIT OR Apache-2.0 | Unix-only dependency in `fraktor-testkit` metrics to query file descriptor limit via `getrlimit(RLIMIT_NOFILE)` |
| `byteorder` | 1.5.0 | #183 | Unlicense OR MIT | Transitive dependency via `hdrhistogram` for endianness conversion during histogram serialization |
| `num-traits` | 0.2.19 | #183 | MIT OR Apache-2.0 | Transitive dependency via `hdrhistogram` providing generic numeric traits |
| `autocfg` | 1.5.1 | #183 | Apache-2.0 OR MIT | Transitive build dependency via `num-traits` (under `hdrhistogram`) for compiler feature detection |
| `regex-lite` | 0.1.9 | #723 | MIT OR Apache-2.0 | Regular expressions for `EventFilter::pattern` in `fraktor-testkit`. Matches partial-match semantics of upstream `scala.util.matching.Regex` (`java.util.regex`) `findFirstIn` via `Regex::is_match`. Zero dependencies. ASCII-only character classes (`\w`, etc.) and case-insensitive matching align with `java.util.regex` defaults (without `UNICODE_CHARACTER_CLASS`). Used with default features (`std`, `string`) in `fraktor-testkit` |

- Licenses for `portable-atomic` 1.15.0 and `portable-atomic-util` 0.2.8 were verified from their published `Cargo.toml` on crates.io (`license = "Apache-2.0 OR MIT"`).
- Because #234 §7.4 did not pin versions, the latest stable versions at writing time were recorded; the Stage 0 PR re-verifies licenses via `cargo metadata` and updates this section if versions differ.
- `critical-section` 1.2.0 (`MIT OR Apache-2.0`) was verified via `cargo metadata` and crates.io `Cargo.toml` by the Stage 0 implementer (`portable-atomic` 1.15.0 declares `critical-section = { version = "1", optional = true }`).
- `portable-atomic` 1.15.0 and `portable-atomic-util` 0.2.8 versions and licenses were confirmed via `cargo metadata` in Stage 0 and match this table.
- `hdrhistogram` 7.6.0 (`MIT/Apache-2.0`) and `libc` 0.2.191 (`MIT OR Apache-2.0`) were verified via `cargo metadata` in #183. Both are direct dependencies only of `fraktor-testkit` and do not affect `fraktor-actor` `no_std` (on default Linux targets, `fraktor-actor` pulls `libc` transitively via `getrandom`; this notes only direct dependencies added in #183).
- `byteorder` 1.5.0 (`Unlicense OR MIT`), `num-traits` 0.2.19 (`MIT OR Apache-2.0`), and `autocfg` 1.5.1 (`Apache-2.0 OR MIT`) were verified via `cargo metadata` in #299 as transitive dependencies of `hdrhistogram` (`byteorder` and `num-traits` directly, `autocfg` as a build dependency of `num-traits`).
- `regex-lite` 0.1.9 (`MIT OR Apache-2.0`, no `[dependencies]`) was verified in #723 from `regex-lite-0.1.9.crate`'s `Cargo.toml`, with `Cargo.lock` `checksum` matching the `.crate` SHA-256.

---

## 5. CI integration (`--check`)

### 5.1 Target job and step placement

- `.github/workflows/main-pr-ci.yml` calls `.github/workflows/ci.yml` via `workflow_call` and gates the required `Fraktor CI Gate` check on `jobs.check` (and final step `syn_checker`).
- Updating `jobs.check` in `.github/workflows/ci.yml` makes this mandatory for every PR and `main` push:
  1. Update the `python tests` step to run `tools/license-headers/license_headers_test.py` (unit tests + fixed-seed PBT) and add `tools/license-headers/classify_file_origin_test.py` (run manually until `ci.yml` is updated).
  2. Insert the following step immediately after `Pekko baseline` (before `check:aislop` and `cargo test`):

```yaml
      - name: License headers
        run: uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv
```

- **Why this position**: Pure Python standard library execution finishes in under 1 second, failing fast on missing SPDX headers before Rust builds or `aislop`.

### 5.2 How PRs missing SPDX fail and diagnostic output

- Because `--check` scans every `crates/**/*.rs` file, adding any new `.rs` file (implementation, test, or fixture) without an SPDX header exits 1, failing `License headers` and `Fraktor CI Gate`.
- Example failure output (with actionable fix hint):

```text
checked: 351  apache: 295  dual: 0  held: 55  missing: 1  errors: 1
ERROR missing-spdx crates/actor/bundle/src/kernel/new_feature.rs
Hint: run `python3 tools/license-headers/license_headers.py --apply --kind pekko --source <upstream-path> <path>` for a port, or add a row to docs/design/original-apache.tsv and run it with `--kind original-apache <path>`
```

- Applying `MIT OR Apache-2.0` to a file with a port marker or `Mirrors \`org.apache.pekko.` exits 1 with `ERROR origin-conflict <path>`.
- Changing a manifest-listed file's SPDX without a decision row exits 1 with `ERROR manifest-mismatch <path> expected=<付けるSPDX> actual=<SPDX>` (C5).
- Other exit-1 errors (C5, C6): `ERROR manifest-tampered` (recomputed `付けるSPDX` or `決定の出典` differs from TSV), `ERROR mit-without-decision` (`MIT` expression without a decision row), `ERROR new-file-not-apache` (new file with non-`Apache-2.0` SPDX), `ERROR spdx-grammar` (expression outside the 3 allowed forms), and `ERROR notice-missing` / `ERROR notice-mismatch` (missing or modified copied notice).

---

## 6. Procedure for new ports (proposed addition to `fraktor-migration-intake` skill)

Note: Pending design review approval, `<skills-dir>/fraktor-migration-intake/SKILL.md` is not modified yet. The following section is proposed to be inserted after "Independent design review" or "Zero-case baseline":

```markdown
## License headers and third-party attribution (Policy C + (a))

- Add an `SPDX-License-Identifier` header at the top of every Rust file added under `crates/**/*.rs`. PRs missing headers fail CI (`tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`).
- **Start every new file with `Apache-2.0`, including original code.** Run `python3 tools/license-headers/license_headers.py --apply --kind pekko --source <upstream-path> <path>` to copy upstream file-top notices (ASF, Lightbend, and third-party copyrights) verbatim. For original code, follow Kind 1a and use `--kind original-apache`. When provenance is uncertain, name the possible upstream file in the body and keep its notice; a new Lightbend notice without such evidence fails (#4168).
- **`MIT OR Apache-2.0` can only originate from a row in the decisions file (`docs/design/issue-206-origin-decisions.tsv`).** Writing an expression containing `MIT` in a new file fails CI with `mit-without-decision`. Expanding original files to `MIT OR Apache-2.0` is done later by the owner in the decisions file (grants can be widened later, not revoked). List paths and reasons for files believed to be original in the PR body and report.
- **Default uncertain files to the safe side (Pekko-derived, `Apache-2.0`).** `MIT OR Apache-2.0` becomes irrevocable the moment it is pushed to any branch of the public repository (before merging to `main`), so never default uncertain files to original.
- If the upstream source file is covered by `pekko/LICENSE`'s third-party appendix (line 203 onward: Unlicense, BSD, Caffeine, commons-io, etc.), retain all copyright notices and license texts intact and note them in design review and the PR body. Ask the owner whether to add the third-party license to SPDX or update `Cargo.toml` `license` (decision expressions allow only `Apache-2.0 AND <id>`, and only humans expand the allowlist).
- **Treat tests and implementations referencing upstream names as uncertain** (citing Pekko `Type.method`, writing `corresponding to` or `the ported`, etc.).
- Include a ``Mirrors `org.apache.pekko.…` `` line or port marker in files applied with `--kind pekko` so C3 also blocks future accidental relabeling.
- **Run both checks before pushing** (CI runs after push, when publication has already occurred):
  1. `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` (must exit 0).
  2. `uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py` (must exit 0; verifies changed `.rs` files under `crates/` keep all base upstream notices, that files with a Lightbend notice keep their Pekko evidence, and that new files include required third-party notices, reading upstream from `PEKKO_REPO` or `pekko/`). Both run in the `license` stage of `scripts/check_fast_gates.sh`. If a legitimate reason exists to change notices (such as upstream re-attribution), do not add an exception; escalate to the owner through review.
- Include the following requirement in implementation worker briefs: "Add `Apache-2.0` license headers to every newly created `crates/**/*.rs` file and verify `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` passes before pushing (list any original-file candidates in the report; do not write expressions containing `MIT`)."
```

---

## 7. Invariants, PBT, Quint necessity, adversarial inputs, and impact

### 7.1 Invariants

For the pure file-content functions `apply(text, kind)`, `remove(text)`, `check_file(text)`, and the CLI as a whole:

| ID | Invariant |
|:---|:---|
| I1 | **Round-trip**: For any UTF-8 string `x` without a header (`parse_header(x).state == NONE`) and not a "single-line shebang without newline", and any `k ∈ {pekko, original}`, **if `apply(x, k)` succeeds**, then `remove(apply(x, k)) == x` (byte-exact, preserving BOM, CRLF, leading blank lines, and trailing newline presence). Inputs rejected by `apply` (I3: SPDX in body, or `original` with a C3 marker) fall outside I1 and are verified by I3 and rejection tests (PR #215 CodeRabbit finding). |
| I2 | **Idempotence**: For inputs with no header or a header of the same kind `k`, if `apply(x, k)` succeeds, then `apply(apply(x, k), k) == apply(x, k)`. Inputs with a different header kind are handled by I3. |
| I3 | **Reject kind conflicts and unknown SPDX**: `apply` on an input with a different kind or `UNRECOGNIZED` SPDX block raises an error without changing 1 byte (never duplicates or silently overwrites). `apply` also rejects inputs where `SPDX-License-Identifier:` appears in the body (C1 duplicate) or `original` is requested with a C3 marker (L3). |
| I4 | **Position invariance of marker detection**: `has_pekko_marker(strip_body(x))` yields the same result before and after applying a header (a marker on original line 20 does not fall outside the 20-line window after header insertion). |
| I5 | **Safe non-exact removal without body loss**: For any header block starting with `// SPDX-License-Identifier:` and ending at a known closing anchor, even if years, `Copyright` lines, `LICENSE` references, or the separating blank line (E6) changed, `remove` strips only the header block and preserves every byte of subsequent attribution comments and body. One benign exception: if the separating blank line was deleted and the body itself starts with a blank line, `remove` consumes 1 leading blank line as the separator (L4). |
| I6 | **Fail-first atomicity**: `--apply --manifest` and `--remove` read and validate all target files before writing anything (`走査範囲 = crates` rows equal tracked `crates/**/*.rs`, valid `付けるSPDX`, valid UTF-8, no kind conflict, no unknown SPDX). If any single file fails validation, 0 files are modified. |
| I7 | **Immutability of held files**: `--apply --manifest` never modifies a byte of any row with `付けるSPDX = 保留`. `--check --manifest` fails if any `保留` row carries an SPDX header. |
| I8 | **Manifest count consistency**: Pre-validation counts in `--apply --manifest` match §3.3 (Stage A: 350 `crates` rows, 295 `Apache-2.0`, 55 `保留`, 0 `MIT OR Apache-2.0`). Any mismatch (added/deleted files or stale TSV) halts before writing. |
| I9 | **MIT only from per-file human decisions**: `付けるSPDX = MIT OR Apache-2.0` arises only when the decisions file has a row for that exact path (`@要確認` only accepts `Apache-2.0`). Any `MIT`-containing decision on a strong-evidence row halts the classification script. **Also enforced on files** (design review round 3 H1): a file may carry `MIT` in SPDX only if the decisions file lists that path, and new files may carry `Apache-2.0` only (C5). Manual TSV edits are caught by recomputing from the decisions file. Prototypes M-b, M-c, M-f, M-j, and M-k are verified to fail in `classify_file_origin_test.py` `ManifestCheck`. |

### 7.2 PBT properties and exclusion set

`tools/license-headers/license_headers_test.py` embeds fixed-seed randomized tests using only Python's standard library (`random.Random(seed)`, at least 5,000 cases per property, structured as pure functions reproducible under `hypothesis`). Generators mix ASCII, Japanese text, UTF-8 BOM (`\ufeff`), shebang (`#!/...`), `#![...]`, `//!`, `///`, CRLF, LF, mixed newlines, empty files, leading blank lines, missing trailing newlines, U+2028/U+2029, port markers (line 1, line 20, line 21, false-positive phrases), and header fragments.

| Property | Specification |
|:---|:---|
| P1 (Round-trip) | For `x` with `parse_header(x).state == NONE` and not a single-line shebang without newline, whenever `apply(x, k)` succeeds, `remove(apply(x, k)) == x`. The generator also produces rejected inputs and reports their share so P1 never passes vacuously. |
| P2 (Exclusion set safety) | On the exclusion set (single-line `#!/...` without newline), both `apply` and `check` always return an error and never corrupt or inconsistently transform the input. |
| P3 (Idempotence) | Whenever `apply(x, k)` succeeds with `y`, `apply(y, k) == y`. |
| P4 (Kind conflict rejection) | `apply(apply(x, pekko), original)` always errors, and vice versa. |
| P5 (Check consistency) | `y = apply(x, k)` always passes `check_file(y)` except for contradictory cases (`k == original` with `has_pekko_marker(x)` or existing `SPDX-License-Identifier:` in body). `remove(y)` always fails `check_file`. |
| P6 (Non-destructive removal of mutated headers) | Prepending a known-anchor header with mutated years, Copyright lines, or blank-line presence before any body `body` (including bodies starting with `// Ported from Pekko` or `//!`) produces `y` where `remove(y)` loses 0 bytes of `body` and `apply(y, same_kind)` never duplicates SPDX. |

### 7.3 Quint necessity

- **Not needed** (agreed in previous review F5).
- Rationale: This tool performs independent pure text transformations per file with no concurrency, locks, queues, retries, restarts, loop bounds, or multi-actor interaction. Per-file state has only 5 values (`{NONE, APACHE, DUAL, EXTERNAL, UNRECOGNIZED}`), and transitioning from Stage A to Stage B is a one-way human procedure (adding decision rows and regenerating the TSV), not a tool state machine. Unit tests and PBT cover it exhaustively.

### 7.4 Adversarial inputs

| Input | Potential failure | Mitigation in this design |
|:---|:---|:---|
| **CRLF (`\r\n`) and mixed newlines** | Newline normalization breaks round-trip | Read and write with `open(..., encoding="utf-8", newline="")`. Use `\r\n` for inserted header if file contains `\r\n`, else `\n`. Never alter body newlines |
| **UTF-8 BOM (`\xef\xbb\xbf`)** | Comment before BOM causes `rustc` `unknown start of token: \u{feff}` (previous review E3) | Separate BOM as prefix and insert, recognize, and remove headers immediately after BOM (compilable and byte round-trip) |
| **shebang (`#!/...`)** | Comment before line 1 breaks script execution | Separate line 1 as shebang only when it starts with `#!` and the first non-whitespace char after `#!` is not `[` (matching `rustc`, L3); operate starting on line 2. Reject single-line shebang without newline (P2) |
| **`#![...]` inner attributes and `//!` inner docs** | Header merges with attributes/rustdoc or `--remove` deletes `//!` | Plain `//` comments + 1 blank line before `#![...]` / `//!` is valid in Rust, `rustdoc`, `syn-check`, and `rustfmt` (verified across 263 `//!` files in `crates/`). Block scan stops at `///` and `//!` |
| **Existing SPDX (valid, legacy, year-edited, #218 Copyright, missing blank line, unknown expression, duplicate SPDX)** | Exact-match logic duplicates headers or fails to remove (F1 / E1 / E6) | Structured block recognition + closing anchor (§3.4.3). Unknown expression or missing anchor halts with error. Second `SPDX-License-Identifier:` in body fails `--check` |
| **Copied upstream notices (§3.1)** | Mis-formatting (`/* */`, ` * ` indentation, `//` lines, blank lines) breaks verbatim fidelity; lines > 100 chars get wrapped by `rustfmt` `wrap_comments` | Fix formatting rules in §3.1 and reuse `leading_blocks` from the classification script. Verify copied lines match upstream in tests. Refuse apply if any copied line exceeds 100 chars |
| **Malformed decisions file** (missing columns, unknown path, duplicate row, MIT on strong evidence) | Silently drops human decisions or misapplies MIT | Classification script halts with line number and writes nothing (§3.3 "Human decisions") |
| **Generated files, test fixtures, canonical copies** | Breaks generated outputs, line-sensitive tests, or hash-pinned scripts | Restrict scanning to `crates/**/*.rs` (excluding `target/`). Currently 0 generated files or `build.rs` in `crates/`. `tools/syn-check/tests/` (254 files) and `scripts/aislop-check-bootstrap.mjs` are excluded. No implicit `@generated` skip (avoids loopholes) |
| **Non-UTF-8 bytes** | Crashes mid-run with `UnicodeDecodeError` traceback (previous review E7) | Catch during pre-read phase, print error with path, exit 1 with 0 writes |
| **Unicode newlines (U+2028 / U+2029 / U+0085)** | Python `str.splitlines()` splits on them, shifting line numbers and block boundaries | Never call `splitlines()`; split strictly on `\r\n` and `\n` |
| **Empty file, blank-only, leading blank lines, no trailing newline** | Extra or missing blank line breaks `remove(apply(x)) == x` | Emit/consume 0 separating blank lines for empty body and exactly 1 for non-empty body (§3.4.3) |
| **False-positive markers (`Imported from Pekko`, etc.), line-21 boundary, edited markers** | False positives (F2), boundary miss (F8), orphaned header (F4) | Case-sensitive `\b` regex, strict 20-line body window, marker-independent full scan for `--remove` and `--check` |
| **Marker-definition drift between classification script and header tool** | `classify_file_origin.py` currently uses `apply_ported_headers.py`'s legacy marker regex (case-insensitive, no `\b`); tightening only the tool causes drift between TSV and C3 | In step 2 (§8.1), have `classify_file_origin.py` import the strict marker regex (`\b(Ported from\|Port of\|Checked against) Pekko\b`) from `license_headers.py`, regenerate the TSV, and verify counts (52 port markers) and `--check --manifest` match §3.3. Escalate any differing row to the owner. On the current tree, legacy and strict definitions match the exact same 52 files under `crates/` |

### 7.5 Impact on upstream, persisted data, public API, and guardrails

- **Upstream (`pekko/`)**: None (unmodified).
- **Public API and runtime behavior**: Only adds line comments to `crates/**/*.rs` and `license` metadata to `Cargo.toml`. No change to public Rust types, signatures, or runtime behavior.
- **Persisted data and ledger (`ledger/nodes.yaml`)**: Ledger stores file paths only (no line numbers), so `pekko_baseline`, `relocate_nodes`, and `report_ledger_1to1` are unaffected.
- **Guardrails**:
  - `cargo fmt` (stable / nightly): Max header line length is 81 chars (within `comment_width = 100`), producing 0 formatting diffs.
  - `syn-check`: Plain `//` comments do not affect AST or `rustdoc` (`///`/`//!`) blocks.
  - `aislop`: Excluding `executor_value.rs` (1,767 lines, already accepted in `scripts/aislop-accepted.json`), the longest non-test implementation file under `crates/` is `frequency_list_value.rs` (622 lines). Adding at most 31 lines (including blank separator) causes 0 files to cross the `complexity/file-too-large` threshold (> 1,100 lines).
  - Line-number references under `docs/goals/`: All 15 `crates/.../*.rs:<line>` references (`docs/goals/issue-105-status-reply.md`: 13, `docs/goals/issue-96-supervisor-tree.md`: 1, `docs/design/issue-207-unhandled.md`: 1) shift by 16-31 lines (Pekko-derived) or 7 lines (original). Because they are historical compiler outputs and investigation logs outside `check-refs`, keep them unchanged (F10).

---

## 8. Rollout sequence and rollback

### 8.1 Rollout sequence

**A revision becomes public as soon as it is pushed to any branch of the public repository** (§2.3), before merge. Stage boundaries are therefore defined by what is safe to push: Stage A publishes `Apache-2.0` only; Stage B publishes `MIT OR Apache-2.0` (Decision 6.1).

| Step | Work | Exit gate |
|:---:|:---|:---|
| 0 | **Independent design review** (round 3 done; awaiting re-review of changes) | Uninvolved Claude Opus (`claude-opus-5-5`) reviews this design and all findings are resolved as Fix / Separate issue / Won't fix (round 3 responses in §10) |
| 1 | **Finalize classification table and decisions** | Committed TSV (433 rows), classification scripts, decisions file (`@要確認` bulk `Apache-2.0`, Decision 6.2), and candidate list. Gate: regenerating TSV from scripts and decisions file matches byte-for-byte |
| 2 | **Tool updates and verification** | Implement `tools/license-headers/license_headers.py` and `license_headers_test.py` (F1-F8, PBT, §3.1 upstream notice copying, C5, C6 with `表示のハッシュ`, external headers, L3 rejections, I6-I9 tests) and delete legacy `apply_ported_headers.*`. Align `classify_file_origin.py` to the strict marker regex, regenerate TSV, and confirm counts match §3.3 (last row of §7.4). All tests pass |
| A | **Stage A: apply and push `Apache-2.0` only** | Delete `LICENSE`; add `LICENSE-APACHE` (201 lines), `NOTICE` (74-line upstream + verbatim `pekko/LICENSE` hash-prospector lines 272-299 and Caffeine lines 303-305), Stage A `README.md` (§2.5), `license = "Apache-2.0"` in each `Cargo.toml`; update `fast_frequency_sketch.rs` inline comment to upstream lines 334-336; add 85-entry known exceptions list ([`issue-206-known-exceptions.md`](./issue-206-known-exceptions.md), marking year/holder unverified); run `--apply --manifest` for the 295 `Apache-2.0` files (leaving 55 `保留` untouched); add CI `License headers` (`--check --manifest`, passing with `held 55`). Gate: `--check --manifest` exits 0 with `held 55`, plus `cargo test`, `clippy`, `fmt`, `syn-check`, `aislop`, all Python tests, and ledger checks exit 0. **Before pushing, verify `git grep -l 'MIT OR Apache-2.0' -- crates` returns 0 files and `LICENSE-MIT` does not exist** |
| B1 | **Candidate verification** | An uninvolved reviewer checks all 55 files in the [candidate list](./issue-206-mit-candidates.md) one by one against upstream Pekko 2.0.x (confirming no matching type, function, or test structure) and records results and rationale. Decision per file is made by a single run of Muse or Claude; Pi only gathers evidence (Decision 7.4). `tools/syn-check`'s origin is confirmed as the owner's public repository `j5ik2o/fraktor-rs` `lints/` (Decision 7.3, note below) |
| B2 | **Owner approval** | Owner reviews the verification list (counts and per-file rationale) and adds per-file rows to the decisions file (`MIT OR Apache-2.0` for confirmed original files, `Apache-2.0` for the rest). Regenerate TSV so 0 `保留` rows remain |
| B | **Stage B: apply and push `MIT OR Apache-2.0`** | Add `LICENSE-MIT`, Stage B `README.md` (dual-license + contribution clause, §2.5), `tools/syn-check/Cargo.toml` `license = "MIT OR Apache-2.0"`, and apply headers via `--apply --manifest` per B2. Gate: `--check --manifest` exits 0 with `held 0` and all Stage A checks pass. **This push publishes the `MIT OR Apache-2.0` grant irreversibly** |
| 5 | **Merge PR #215** | Verify all required checks are green and 0 unresolved threads remain, then merge (grants are already public as of the Stage A and Stage B pushes) |
| 6 | **Update porting workflow skill** | Apply §6 procedure to `<skills-dir>/fraktor-migration-intake/SKILL.md` |

**Stages B1-B are deferred for now** (Decision 7.5). After Stage A, the 55 candidate files remain `保留` (no header, covered by crate-level `license = "Apache-2.0"`).

Note on `tools/syn-check` origin (Decision 7.3): `tools/syn-check/README.md` notes it ported 10 of the dylint lints from legacy `fraktor-rs` onto `syn`, citing `j5ik2o/fraktor-rs` commit `fea328f`. Design review round 3 confirmed that `j5ik2o/fraktor-rs` is a public repository with `LICENSE-MIT`, commits to `lints/` (12 `*-lint` crates) are `j5ik2o` (Junichi Kato) 52, `renovate[bot]` 9 (dependency updates), and Copilot agent 1 (co-authored with `j5ik2o`), and all 15 commits to `tools/syn-check` in this repository are by Junichi Kato (`git log -- tools/syn-check`). Because it originates from the owner's own repository, MIT proceeds.

Stage A and Stage B are separate pushes. Any candidate found to be Pekko-derived in Stage B simply receives an `Apache-2.0` decision row without changing anything published in Stage A.

### 8.2 Rollback (reversible vs. irreversible scope)

#### Reversible operations

- **Revert applied headers**:
  ```bash
  python3 tools/license-headers/license_headers.py --remove
  ```
  Removes all tool-managed license header blocks (both kinds, including legacy and modified variants) across `crates/**/*.rs` without relying on manifest or markers. Skips and lists external headers allowed by the decisions file. Fully reverts local working trees and pre-push commits.
- **Reclassify individual files**: Add or edit rows in the decisions file, regenerate the TSV, and rerun `--remove` followed by `--apply --manifest`. Before push, reclassifications in either direction leave no public trace.
- **Reclassify after push**: Expanding from `Apache-2.0` to `MIT OR Apache-2.0` (when a `要確認` file is later confirmed original) can be done at any time by the copyright holder. Narrowing in reverse is covered below.
- **Revert tool, CI, README, and `Cargo.toml` changes**: Standard `git revert` (does not revoke already-published license grants).

#### Irreversible operations (F3, H1)

- **License grants on any revision pushed to a public branch**: Pushing `LICENSE-APACHE`, `LICENSE-MIT`, the README License section, or file `SPDX-License-Identifier` headers to any branch of a public repository **irrevocably grants** those licenses on that revision (Apache License 2.0 Section 2 perpetual/irrevocable; MIT perpetual grant), regardless of merge status. Deleting files, running `git revert`, or narrowing a file from `MIT OR Apache-2.0` to `Apache-2.0` later does not revoke the grant for anyone who obtained the pushed revision.
- **However, an MIT label mistakenly placed on a Pekko-derived file is not a valid grant**, because the owner can only grant MIT on code they authored. Correcting it back to `Apache-2.0` is both meaningful and obligatory; record the reason in that PR.
- This irreversibility is the foundation for defaulting uncertain files to `Apache-2.0`, splitting Stage A and Stage B so `MIT OR Apache-2.0` waits for verification and owner approval, and blocking unauthorized relabeling in CI with `--check --manifest`.

---

## 9. Responses to design review round 2 (`pr215-design-review2.md`, pinned `b6a4d69`)

Dispositions are Fix, Separate issue, or Won't fix. Items settled by owner decision (2026-11-26, Premise 6) cite their decision number.

| # | Severity | Finding summary | Disposition | Rationale and changes |
|:---|:---|:---|:---|:---|
| H1 | High | Classification misses could put `MIT OR Apache-2.0` on Pekko-derived files and publish them on push | Fix | Added 3 H1 rules (case-insensitive type match, `Type.method`, and `corresponding to` / `the ported` / `original \`X\``), moving the exact 6 flagged files from the previous 60 to `要確認` (§3.3). Also added rule 4 (third-party code mentions) and line-wrapped `the original` (catching `murmur3.rs` from `main`). Per Decision 6.1, split Stage A (`Apache-2.0`) ahead of Stage B (`MIT OR Apache-2.0` after 1-by-1 verification and owner approval, §8.1). Corrected irreversibility point to push time (§2.3, §8.2) and noted that mistaken MIT on Pekko-derived files is invalid and must be corrected (§3.3, §8.2). Placed 55 candidates in [candidate list](./issue-206-mit-candidates.md) for independent verification |
| H2 | Med-High | Netty copyright notice from `DnsSettings` missing from headers; "only commons-io" claim was wrong | Fix | Per Decision 6.4, copy upstream file-top notices verbatim (§3.1). Mechanically scanned upstream for third-party notices and recorded them in TSV `第三者の表示` (Netty 15, Ben Manes 24, scala-library 5, hash-prospector 1; §2.1). Fixed §2.1 and added upstream notice copying steps to §6 |
| M1 | Medium | CI C3 only protects part of Pekko-derived files; C3 `Mirrors` window unclear | Fix | Per Decision 6.5, CI runs `--check --manifest` covering all 433 TSV rows and all new files (C5, §3.4.4); relabeling existing files requires decisions + TSV diffs. Clarified that C3 `Mirrors` scans the full file (C3 covers 128/295; C5 covers the remaining 167) |
| M2 | Medium | Regenerating TSV overwrites manual owner decisions | Fix | Per Decision 6.5, separated human decisions into [`issue-206-origin-decisions.tsv`](./issue-206-origin-decisions.tsv), overlaid at the end into `付けるSPDX` and `決定の出典`. Recorded Decision 6.2 (`@要確認` -> `Apache-2.0`) on row 2 (§3.3 "Human decisions") |
| M3 | Medium | Files with third-party SPDX fail `--check` and halt `--remove` | Fix | Per Decision 6.5, `(path, expression)` pairs in the decisions file act as the allowlist: C1 accepts them and `--remove` skips and lists external headers (§3.4.2, §3.4.4). Proposed `Apache-2.0 AND Unlicense` for `fast_frequency_sketch.rs` was placed as a `#` proposal awaiting owner decision (later removed per Decision 7.1) |
| M4 | Medium | Missing contribution clause causes external contributions to arrive under `Apache-2.0` only | Fix | Per Decision 6.5, added the standard Rust dual-license contribution clause and `Apache-2.0`-only clause for Pekko-derived files to `README.md` in Stage B (§2.5) |
| L1 | Low | Unsubstantiated "confuses simple audit tools" claim for `Cargo.toml`; verify `syn-check` origin | Fix | Per Decision 6.3, kept `license = "Apache-2.0"`, removed the unsubstantiated claim, and acknowledged the compound expression as valid (§4.1). Added `syn-check` origin verification to Stage B1 (§8.1, candidate list) |
| L2 | Low | Changing 1 word of a closing anchor turns blocks `UNRECOGNIZED` and halts `--remove` | Fix | Specified fixed anchor wording; if ever changed, retain legacy anchors in the known list and add reapplication tests (§3.4.3) |
| L3 | Low | Hand-written SPDX mid-file causes duplication; `--kind original` allowed on marked files; shebang check differed from `rustc` | Fix | `apply` now checks C1 duplicate and C3 marker conflicts before writing (§3.4.2, §7.1 I3). Aligned shebang rule to `rustc` (first non-whitespace char after `#!` is not `[`, §3.4.3). Implemented in step 2 |
| L4 | Low | If separating blank line is deleted and body starts with blank line, `remove` deletes 1 blank line | Fix | Documented this benign 1-line exception in I5 (§7.1) |
| L5 | Low | ASF notice was paraphrased; Lightbend years were hardcoded | Fix | Per Decision 6.4, copy ASF and per-file Lightbend lines verbatim (§3.1), fixing the 11 standard-ASF upstream files as well. Owner decides #218 closure (§1.3) |
| L6 | Low | Original header year and multi-contributor policy unspecified | Fix | Per Decision 6.4, copyright holder is fixed to `Junichi Kato`; year is first publication year (`--apply --kind original` writes current year, §3.1); external contributions covered by README clause (M4) |
| L7 | Low | Filesystem walk silently skipped `pekko` subdirectories under `crates/` | Fix | Switched target discovery to `git ls-files` with no directory-name exclusions under `crates/` in both classification script (§3.3) and header tool (§3.4.1) |

#### Additional changes in this revision outside review findings

| Change | Rationale |
|:---|:---|
| Merged `main` (`f54008c`) and re-measured (`crates/**/*.rs`: 324 -> 350) | #205 (`FrequencySketch`), #207, and #223 landed on `main`; stale inventory missed 26 files and `FrequencySketch` third-party notices (the exact M3 case), and CI merge-parents check rejects behind-`main` PRs |
| Added rule 4 and line-wrapped `the original` | H1's 3 rules alone left `murmur3.rs` (scala-library `MurmurHash3`) and `sketch_depth.rs` classified as original; default uncertain files to `Apache-2.0` (Decision 6) |
| Added `原典ファイル` and `第三者の表示` columns | Enables mechanical verbatim notice copying per file (Decision 6.4, §3.1) |
| Split classification script into 4 modules, added tests, removed `--out-md` | Hit `aislop` `complexity/file-too-large` (400 lines); fixed code instead of adding an allowlist entry. Summary tables previously produced by `--out-md` live in §3.3 |

---

#### PR #215 review bot findings (6 CodeRabbit comments on `2b43004`)

| Location | Finding | Disposition | Details |
|:---|:---|:---|:---|
| Design §7.1 I1-I2, §7.2 P1 | Exclude inputs rejected by `apply` from round-trip and idempotence | Fix | Scoped I1, I2, and P1 to "if `apply(x, k)` succeeds"; rejected inputs are covered by I3 and rejection tests |
| `NOTICE` | Omitted-sections note did not match current ports (Netty, scala-library) | Fix in Stage A | Replaced with full verbatim upstream `NOTICE` in Stage A (§2.4, §8.1); root files wait for independent design review |
| `apply_ported_headers.py` `--list` | Reported pre-write status instead of post-write | Fix in new tool | Confirmed (`entries` held pre-write content). Legacy tool is deleted in step 2; §3.4.2 specifies post-write status for the new tool |
| `classify_file_origin.py` | Exception leaked temporary extraction directory | Fix | Wrapped extraction and indexing in `open_pekko` context manager with cleanup on any exception or partial extraction; added test |
| `origin_evidence.py` `mention_evidence` | Line with bare `org.apache.pekko` produced `None` evidence and crashed before TSV write | Fix | Added bare `org.apache.pekko` fallback match and test; TSV output unchanged on current tree |
| `origin_pekko.py` `--pekko-tree` | Reused a different revision's tree merely because `build.sbt` existed | Fix | Dedicated pinned-commit directory validated by `.pekko-commit` marker (halts without deleting on mismatch); added test |

CI's `relocate_nodes.py check` also failed on legacy moved IDs cited in TSV `根拠の中身` (hidden since `b6a4d69` because the merge-parents check failed earlier). Legacy IDs in `根拠の中身` are now replaced with `<移動前の id>` (§3.3).

---

## 10. Responses to design review round 3 (`pr215-design-review3.md`, pinned `365d6da`)

Dispositions are Fix, Separate issue, or Won't fix. Per owner directive (do not expand scope), labor-intensive Low findings were recorded one per line as separate issues in the PR body.

| # | Severity | Finding summary | Disposition | Rationale and changes |
|:---|:---|:---|:---|:---|
| H1 | High | Authors could assign MIT to new files unilaterally and publish it on push | Fix | Added rule "expressions containing `MIT` only come from the decisions file" to §3.2 and C5 (§3.4.4); new files allow `Apache-2.0` only. Updated §6 to start all new files with `Apache-2.0` and run `--check --manifest` before push. Enforced I9 on files (§7.1). Implemented in `origin_decisions.manifest_errors` and verified prototype M-f fails in `ManifestCheck` |
| M1 | Medium | Manual TSV edits could bypass the decisions file and I9 | Fix | C5 recomputes `付けるSPDX` and `決定の出典` from `判定`, `根拠の種類`, `要確認`, and the decisions file, failing with `manifest-tampered` on mismatch. Deleting a row still cannot pass MIT due to H1, and row deletion is caught by pre-push regeneration + `cmp` (§3.4.4, §6). Verified prototypes M-b, M-c, and M-j fail in `ManifestCheck`. CI does not regenerate because CI has no upstream checkout |
| M2 | Medium | Unvalidated decision expressions let MIT bypass strong-evidence guards | Fix | Restricted decision expression grammar to 3 exact forms with line-numbered errors (§3.3, `origin_decisions.valid_expression`). Treated any `MIT`-containing expression as MIT (`mentions_mit`) across strong-evidence guards, C3, and new-file checks. Verified all 6 spellings tested by review halt and prototype M-k fails |
| M3 | Medium | Copied upstream notices were not enforced in CI | Fix (design) | Added C6 to §3.4.4 verifying third-party notice lines in headers and copied-block SHA-256 against new TSV column `表示のハッシュ`, with test plan. Implemented in step 2 |
| L1 | Low | Insufficient evidence for `Apache-2.0 AND Unlicense`; uncommenting `#` could activate a proposal | Fix | (a)(b) Owner Decision 7.1 sets `Apache-2.0` only (`Cargo.toml` stays `Apache-2.0` per Decision 6.3, §2.1). (c) Proposal lines must leave `決めた人` empty (non-empty halts) and `日付` must be a valid `YYYY-MM-DD` date (§3.3, `DecisionFile` tests). Removed the proposal row per Decision 7.1 |
| L2 | Low | Insufficient basis to close #218 (85 files use default notice) | Fix | Per Decision 7.2, close #218 after the application PR merges with C6 and an 85-entry known exceptions list (reasons + unverified year/holder) placed in the Stage A PR (§1.3, §3.1) |
| L3 | Low | Third-party origins lacking a file-top `Copyright` (only in `LICENSE` appendix) are not found mechanically | Separate issue | 0 occurrences today; future porting risk recorded as a separate issue in the PR body |
| L4 | Low | Verification criteria only checked Pekko (not JDK behavior references, etc.) | Separate issue | Because Stage B is deferred (Decision 7.5), adding this to Stage B1 criteria is recorded as a separate issue in the PR body |
| L5 | Low | §6 wording said "publish to `main`" and worker brief said `--check` | Fix | Updated to "at push time" and `--check --manifest` (§6) |
| L6 | Low | External contributions arriving between Stage A and Stage B | Separate issue | Because Stage B is deferred (Decision 7.5), verifying no non-owner commits exist during Stage B1 is recorded as a separate issue in the PR body |

Summary of owner decisions (rounds 2 and 3) applied:

| Decision | Where applied |
|:---|:---|
| 7.1 `fast_frequency_sketch.rs` is `Apache-2.0` only; corrected rationale (Unlicense = hash-prospector, Caffeine = Apache-2.0); verified hash-prospector code | Premise 7.1, §1.2, §2.1 (upstream check), §2.4, §3.3; removed proposal row from decisions file |
| 7.2 Close #218 after application PR merges with C6 and 85-entry list; include ASF notice on all 85 | Premise 7.2, §1.3, §3.1, §3.4.4 C6 |
| 7.3 `syn-check` originates from owner's repo; keep MIT | Premise 7.3, §8.1 note, [candidate list](./issue-206-mit-candidates.md) |
| 7.4 MIT verification by Muse or Claude; Pi gathers evidence only | Premise 7.4, §8.1 B1, candidate list |
| 7.5 Defer Stage B for now | Top status, Premise 7.5, §8.1 |

---

## Appendix: measurement commands

```bash
# Count target files by crate (tracked files only)
git ls-files 'crates/**/*.rs' | awk -F/ '{print $1"/"$2}' | sort | uniq -c

# Commit authors and years on origin/main
git shortlog -sne origin/main
git log origin/main --format='%ad' --date=format:'%Y' | sort -u

# SHA-256 of pure Apache-2.0 text (lines 1..201) and full upstream NOTICE (74 lines)
git -C "$PEKKO_REPO" show 9fbd2283b1cf701c90a1223bf621942c191db61f:LICENSE | sed -n '1,201p' | shasum -a 256
git -C "$PEKKO_REPO" show 9fbd2283b1cf701c90a1223bf621942c191db61f:NOTICE | shasum -a 256

# Regenerate classification TSV and verify byte-exact match
PEKKO_REPO=/path/to/pekko uv run --with pyyaml python3 tools/license-headers/classify_file_origin.py --out-tsv /tmp/origin-check.tsv
cmp /tmp/origin-check.tsv docs/design/issue-206-file-origin.tsv

# Run classification script tests (no upstream git required)
python3 tools/license-headers/classify_file_origin_test.py

# Count needs-review rows by scope (116 and 83)
awk -F'\t' 'NR > 1 && $5 == "要確認" {print $7}' docs/design/issue-206-file-origin.tsv | sort | uniq -c

# Count target SPDX values under crates (Apache-2.0: 295, held: 55)
awk -F'\t' 'NR > 1 && $7 == "crates" {print $8}' docs/design/issue-206-file-origin.tsv | sort | uniq -c

# List files receiving third-party notices (39 files)
awk -F'\t' 'NR > 1 && $11 != "" {print $1 "\t" $11}' docs/design/issue-206-file-origin.tsv

# Check for Pekko/Akka/Lightbend mentions in tools/syn-check/src
rg -i 'pekko|akka|lightbend' tools/syn-check/src/

# Count crates/*.rs:<line> references under docs/
git grep -cE 'crates/[^ ]+\.rs:[0-9]+' -- docs/
```
