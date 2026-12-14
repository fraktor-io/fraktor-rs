# DGX Spark Operational Rules

English | [日本語](spark-operation-rules.ja.md)

Established by owner directive (2026-11-12). Replaces earlier provisional rules on Spark usage (such as per-line concurrency caps).

## 1. Baseline Stance

- Treat Spark (DGX Spark x4, DeepSeek V4.1 Flash, vLLM) as infrastructure that should normally be active, not idle. Sustained idle power draw (~157 W across 4 nodes) counts as underutilization.
- Utilization is visible in sparkDash (`http://10.0.1.30:5555`) and Grafana (port 3000). Include one utilization line in the cross-cutting morning summary (`Spark: current XX W / 24h output XXM tokens (24h energy X.X kWh)`), sourced from sparkDash `/api/fleet-energy` (`currentWatts30s`, `outputTokens24h`, `energy24hKwh`). Because this API is LAN-only, fetch it via SSH + `curl` through the Mac mini (first introduced in the 2026-11-12 evening handoff; see §5).

## 2. Division of Labor (Primary Split, Not Fallback)

- Route procedural, repeatable tasks (implementation, verification, code reading, high-volume processing, executing pre-decomposed backlogs) to Spark (DeepSeek) by default.
- Reserve strong cloud models for judgment, design, and contract work. This split is for quality, not merely quota savings.
- When cloud rate limits tighten, keep lines moving by executing Spark-side backlog items.

## 3. Concurrency (Global Budget and Water-Level Gauge)

Revised by owner decision (2026-11-12 evening). The earlier per-line "target concurrency 8" guideline is retired.

### 3-1. Global Budget: 16

- The concurrency budget is **16 across the entire DGX fleet**, not a per-line entitlement. With 6 coordinator lines (`fraktor`, `corporate-site`, `modern-ddd-book`, `ddd-principles`, `ESA`, `PPD`), treating "8" as a per-line right would allow up to 48 concurrent jobs—well above the measured capacity of 16. The budget is managed centrally in the cross-cutting DGX Spark ops thread.
- Each line uses capacity freely within the global budget of 16 without per-dispatch declarations or approvals. A single line may exceed 8 as long as fleet-wide concurrency stays within 16.
- Server-side concurrency is also capped: production vLLM runs with `--max-num-seqs 16` (verified 2026-11-12 on `spark1` process args). Excess requests queue inside vLLM rather than running concurrently; impact manifests as increased latency rather than compute contention, with no cross-line priority. Changing the budget from 16 requires changing this launch flag and restarting vLLM.
- Empirical basis (§5): short I/O scales linearly up to 8 with no latency degradation; long inputs scale aggregate tok/s up to 16 with minimal per-request slowdown and no sharp knee up to 16. Short I/O at concurrency 16–32 roughly halves per-request speed, so the budget is set to 16 for now.
- Adjust the budget only via measurement (sweeping concurrency and inspecting total and per-request throughput), recording results in §5 and redistributing the updated budget to all coordinators.

### 3-2. Gauge-Based Monitoring (No Leases)

- Do not build a reservation/lease ledger. Monitor actual load at a single gauge using vLLM metrics and sparkDash telemetry rather than line self-reports.
- Metric endpoints (established 2026-11-12):
  - vLLM `/metrics`: read `http://100.121.40.66:8000/metrics` from the Muse VM via the Tailscale tunnel proxy (`HTTPS_PROXY` port 3130; default egress proxy port 3128 returns an empty reply). Track `vllm:num_requests_running`, `vllm:num_requests_waiting`, `vllm:generation_tokens_total` (delta for generation tok/s), and `vllm:kv_cache_usage_perc`.
  - sparkDash API (`/api/fleet-energy`, etc.): LAN-only, read via SSH + `curl` on the Mac mini for power and 24h token counts.
- Monitoring hook `dgx-spark-watch` (120 s interval, reporting to this thread) alerts **only on sustained conditions**, never single-sample spikes:
  - `num_requests_waiting > 0` for 3 consecutive checks
  - Saturation (`num_requests_running == 16` with a non-empty queue) for 3 consecutive checks (adjusted 2026-11-12 because `--max-num-seqs 16` caps running count at 16)
  - `num_requests_running >= 8` with per-request generation speed `< 10 tok/s` for 3 consecutive checks
  - Endpoint unreachable for 5 consecutive checks
- When sustained degradation is reported, lines throttle voluntarily (reducing concurrent dispatches or deferring backlog work). The monitor never auto-stops, queues, or arbitrates.
- These rules supersede older limits ("max 2 concurrent", "target 8 per line") in legacy profiles or prompts; coordinators should update their instructions accordingly.

## 4. Patrols and Cleanup

- Run patrol and cleanup (`garbage-sweep.md`) jobs on Spark, not cloud quota.
- Move any repeatable inventory, status-check, or cleanup routine to Spark rather than cloud models.

## 5. Measurement Log

- 2026-11-12: Concurrency 1 / 4 / 8 achieved 41 / 167 / 369 tok/s (~220 output tokens, median latency 4.5 / 4.4 / 4.2 s); no latency degradation with concurrency.
- 2026-11-12 follow-up (short I/O, ~220 output tokens): concurrency 16 reached 152 tok/s total (19 tok/s/req); concurrency 32 (16 active) reached 226 tok/s total (23 tok/s/req). Total throughput still grew, while per-request speed dropped to roughly half of the concurrency-8 rate (~46 tok/s).
- 2026-11-12 follow-up (long input 727 tokens + ~500 output tokens): concurrency 1 / 8 / 16 reached 20 / 136 / 179 tok/s total, with per-request speed 18 -> 17 -> 22 tok/s and no sharp knee up to 16.
- 2026-11-12 21:25: ~157 W total across 4 nodes (idle level), ~2.81M output tokens over 24h.
- 2026-11-12 21:42 (sparkDash `/api/fleet-energy` via mini): 254 W active, 2,828,094 output tokens over 24h (~2.83M), 4.43 kWh over 24h; vLLM metrics: 2 running, 0 waiting, ~1.6% KV cache usage.
- 2026-11-12: Confirmed vLLM `/metrics` (86 KB Prometheus format) is readable from the Muse VM at `http://100.121.40.66:8000/metrics` via Tailscale tunnel proxy port 3130 (default egress proxy port 3128 fails with empty reply).
