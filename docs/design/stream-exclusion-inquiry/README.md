# Decision Materials Before Stream Exclusion Inquiry (#1945 / Refs #1842)

English | [日本語](README.ja.md)

- Created: 2026-12-07
- Upstream reference: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- TCK upstream reference: `reactive-streams/reactive-streams-jvm` tag `v1.0.4` (commit `944163a4b2477a2bebaaada86b0ba910b6302f2f`)
- Policy: **This document does not decide whether to exclude any bundle or test case (the repository owner makes that decision).** Following the owner's policy ("keep Pekko compatibility even after exclusions"), this document organizes only the per-case and per-rule facts and proposed alternatives needed for that decision.

## Bundle Summary

| Bundle | Scope | Files | Cases / Checks | Detailed Document |
|---|---|---:|---:|---|
| Bundle 1 | Java DSL tests (`stream-tests/src/test/java`, `stream-typed/src/test/java`) | 34 | 314 static `@Test` cases (287 mapped to `scaladsl` cases, 27 Rust type-test candidates) + 5 compile-only + 1 abstract base | [bundle1-javadsl-mapping.md](bundle1-javadsl-mapping.md) |
| Bundle 2 | Reactive Streams TCK (`stream-tests-tck`) | 24 | 973 inherited `@Test` cases total (715 targeted by prefix [563 required, 152 optional], 258 `untested`) | [bundle2-tck-rules.md](bundle2-tck-rules.md) |
| Bundle 3 | 8 JVM-specific files | 8 | 49 | [bundles3-5-jvm-specific.md](bundles3-5-jvm-specific.md) |
| Bundle 4 | `InstrumentationPointsSpec` | 1 | 1 | [bundles3-5-jvm-specific.md](bundles3-5-jvm-specific.md) |
| Bundle 5 | `TlsEngineSelectionSpec` (the remaining 83 TLS cases are deferred until after Stage 10 trial and are out of scope) | 1 | 2 | [bundles3-5-jvm-specific.md](bundles3-5-jvm-specific.md) |
