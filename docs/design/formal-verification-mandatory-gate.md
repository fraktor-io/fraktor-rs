# 形式検証必須化（MBT・Quint・Veil・Aeneas/Charon）先行調査・小試作・段階設計

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

状態：第 1 段（`check_pr.sh` の Quint Verify・Lean Verify）と第 2a 段（`lean-verify.yml` と必須の `Lean Verify Gate`）は `main` に入った。第 2b 段は作り直して #1354 で進める。第 3a・3b 段（Veil）は #1353 で「`main` の毎時実行のみ（PR・`merge_group`・`Lean Verify Gate`・`scripts/check_pr.sh` の外）」という運用方針へ確定し、第 1 号仕様（`dead_letter_warning_subscription.qnt`）の登録・ゼロ `sorry` カーネル証明・`xtask veil run`・`lean-verify.yml` の `veil-verify` ジョブを実装した。残り全登録 `.qnt` の段階展開は #1837（31 スライス計画）で進める。

## 1. 目的と到達点

機能追加・改善・バグ修正のすべての PR で、`scripts/check_pr.sh` と CI の両方から形式検証（MBT＋Quint＋Lean Verify［Veil 経由の仕様検証＋Aeneas/Charon 経由の実装検証］）を機械的に必須化する。本設計書は次の 4 点を一次調査と実測に基づいて定める。

1. Veil 経由の Quint 仕様検証のツールチェーン互換性、検証手法の使い分け、1 仕様小試作の実測結果。
2. `scripts/check_pr.sh` の 2 経路（Spark コンテナ・Mac ローカル）で形式検証を黙って素通りさせない構造（第 1 段）。
3. CI 必須化（第 2a 段 `Lean Verify Gate`、第 2b 段 `bug-pr-mbt.yml` の全変更 PR 拡大と `--enforce`、第 3a/3b 段 Veil 組み込み）の実装設計。
4. `merge_group` での Quint/Lean Verify 実行要否と自前 Linux ARM64 ランナーでの実行可否。

---

## 2. (a) Veil 経由の仕様検証：Fail First 調査・1 仕様小試作・設計

### 2.1 Lean 4 / Quint バージョン一次確認結果（Fail First）

| コンポーネント | 参照元（一次確認） | 要求バージョン | Mathlib 依存 |
|---|---|---|---|
| Aeneas / Charon（実装検証） | `tools/lean/lean-toolchain`・`.github/workflows/lean-verify.yml` | Lean `leanprover/lean4:v4.36.0`、Aeneas `nightly-2026.12.04-bdd300b`、Charon `0.1.332` | あり（`lake exe cache get`） |
| Quint CLI（本リポジトリ） | `package.json`（`node_modules/.bin/quint`） | `@informalsystems/quint@0.35.0`（`--backend veil`・`--proofs`・`--trust-smt` 実装済み） | なし |
| Veil 埋め込み（`quint_module`） | `~/.quint/veil/workspace-1f711585ad60c8a2/lean-toolchain`、`verse-lab/veil@57447722`、`fraktor-io/fraktory` PR #74 | Lean `leanprover/lean4:v4.35.0`（`elan` 経由）、`lean-cvc5`（`cvc5-1.3.2`） | なし |

**結論（ディレクトリおよびジョブ分離）**：Aeneas 側（`v4.36.0`＋Mathlib）と Veil 側（`v4.35.0`＋`cvc5`・Mathlib なし）は Lean 4 のマイナー版が異なるため同居させない。

- Veil の Lean 証明ファイルは `tools/lean-veil/` に独立配置し、`tools/lean-veil/lean-toolchain`（`leanprover/lean4:v4.35.0`）を置く。
- ローカル（Mac）では `elan` の `lake` shim（`/etc/profiles/per-user/j5ik2o/bin` 等）を mise 管理の `v4.36.0` より `PATH` 先頭に置いて `quint verify --backend veil` を呼ぶ。
- CI では Aeneas ジョブ（`v4.36.0`）と Veil ジョブ（`v4.35.0`）を別ジョブに分け、`PATH` とキャッシュ（`~/.elan`・`~/.quint/veil`）を分離する（`fraktor-io/fraktory` PR #74 の実績と同じ構成）。

### 2.2 検証手法の書き分け（信頼境界と適用段）

| 手法 | コマンド | 保証の範囲 | 信頼境界（TCB） | Lean カーネル証明か | 適用段 |
|---|---|---|---|---|---|
| コンパイル済み全状態モデル検査 | `quint verify <spec> --backend veil --main <M> --invariant <I>` | 定数を固定した有限モデルの到達可能状態すべて | Quint パーサ/型検査・Veil 埋め込み・Veil モデル検査器・Lean コンパイラ/実行時 | **いいえ** | 新規・変更 `.qnt` の PR 必須ゲート（第 3a/3b 段） |
| 帰納的不変条件（SMT） | `quint verify <spec> --backend veil --inductive-invariant <I>` | 任意の定数パラメータに対する全到達状態 | 上記に加え SMT ソルバ（cvc5）の応答を信頼 | **いいえ**（既定） | 探索補助・中間段階 |
| Lean カーネル証明（SMT 非信頼） | `quint verify <spec> --backend veil --invariants <I> --proofs <file.lean>`（`--trust-smt` なし、SMT 利用時は `set_option veil.smt.trust false` で `lean-smt` 再生） | 任意の定数パラメータに対する全到達状態 | Quint パーサ/型検査・Veil 埋め込み・**Lean 4 カーネル**（3 標準公理 `propext`・`Classical.choice`・`Quot.sound` のみ） | **はい**（`ProofAudit.lean` が `isDefEq` と `collectAxioms` で監査し `sorryAx` と SMT 信頼公理を拒否） | パラメータ化仕様・高重要度不変条件の必須証明（第 3a/3b 段） |

**既存 `.qnt`（80 本）の段階移行計画と新規・変更 `.qnt` の適用ルール**：

- `quint-verify/*.json` に `"veil": true`（全状態モデル検査対象）と任意の `"veil_proof": "tools/lean-veil/<name>.lean"`（カーネル証明対象）を追加する。
- **新規・変更 `.qnt`**：第 3a/3b 段導入以降は原則 `"veil": true` を必須とする（無限状態等でモデル検査不能な仕様のみ、理由＋Apalache 帰納/有界検査または `--proofs` を登録）。
- **既存 `.qnt`**：一括移行はせず、触った PR ごとに `"veil": true`（必要に応じ `"veil_proof"`）へ段階移行する。

### 2.3 1 仕様小試作の実測結果

- **対象仕様**：`crates/actor-testkit/bundle/specs/interface/dead_letter_warning_subscription_contract.qnt`（73 行、`quint-verify/dead_letter_warning_subscription_contract.json` 登録済み、登録済み仕様で最小）。
- **実行環境**：Mac、`heavy-queue run --kind lean`、`LEAN_NUM_THREADS=4`、`./node_modules/.bin/quint`（`0.35.0`）、`elan` Lean `v4.35.0`、warm `~/.quint/veil/workspace-1f711585ad60c8a2` キャッシュ。

| 実験 | コマンド / 条件 | 結果 | 所要時間（wall） | 備考 |
|---|---|---|---|---|
| 1. 全状態モデル検査 | `--backend veil --main dead_letter_warning_subscription --invariant invariant` | PASS（rc=0） | `15.52s`（Quint 報告 `15227ms`） | 33 状態を全探索、違反なし |
| 2. Lean カーネル証明（`sorry` 0） | `--backend veil --invariants subscriptionInvariant --proofs <proof.lean>`（`--trust-smt` なし、`reachable_induction`＋`grind`） | PASS（rc=0） | `13.97s`（Quint 報告 `13712ms`） | `✓ subscriptionInvariant is proved`。Lean 標準 3 公理のみ |
| 3. 負の対照 A（`sorry` 混入） | 証明の `cases hs <;> grind` を `sorry` へ置換して `--proofs` 実行 | FAIL（rc=1、期待どおり） | — | `✗ subscriptionInvariant is not proved: its proof rests on sorryAx` |
| 4. 負の対照 B（不変条件破壊） | `publishDirect` の `directWarnings + 1` を削除して `--backend veil` 実行 | FAIL（rc=1、期待どおり） | `8.94s`（Quint 報告 `8940ms`） | 3 状態の反例（`State 2: directSent=1, directWarnings=0`）を出力 |

#### 試作で発見した Quint 0.35.0 の制約（予約語 `invariant`）

`quint-verify/*.json` の 80 本中 79 本は不変条件名が `val invariant = ...` である（当時の例外は `system_termination.json` の `receiveReentryInvariant` のみで、これも #2688 で `invariant` になった）。`invariant` は Veil DSL の予約語（`Quint/Embed.lean` の `leanKeywords`）であるため、次の挙動差が実測で判明した。

- `--backend veil`（全状態モデル検査）：`val invariant = ...` のまま **成功**。
- `--backend veil --proofs`（Lean カーネル証明）：証明ファイル側で `«invariant»` とエスケープしても、Quint 0.35.0 が自動生成する `Obligations.lean` が `holds% invariant` をエスケープせず出力するため **構文エラー（`unexpected token 'invariant'`）で失敗**する。

**対策**：(1) `--proofs` を書く新規・変更仕様では不変条件名を非予約語（例：`val subscriptionInvariant = ...`、または既存互換のエイリアス `val <name>Invariant = invariant`）にする規約を置く。(2) 必要なら既存の `patches/@informalsystems+quint+0.35.0.patch` と同様に `patch-package` で `Obligations.lean` 生成時の識別子エスケープを追加（あわせて上流報告）する。

### 2.4 必要依存とランナー要件

| 環境 | 必要依存 | キャッシュと所要時間見込み |
|---|---|---|
| Mac（ローカル） | `node_modules/.bin/quint`（0.35.0）、`elan`＋Lean `v4.35.0`（`PATH` で mise の `v4.36.0` より先頭）、`heavy-queue run --kind lean` | `~/.quint/veil` 温存時 10〜20 秒/仕様 |
| Spark（自前 Linux ARM64） | `quint 0.35.0`、`elan`（`aarch64-unknown-linux-gnu`）＋Lean `v4.35.0`（`linux_aarch64`）、`clang`＋`libc++-dev`＋`unzip`（`lean-cvc5` が `cvc5-Linux-arm64-static.zip` を展開し `ffi.cpp` をビルド） | 永続キャッシュボリュームに `~/.elan`・`~/.quint/veil` を置けば 2 回目以降数十秒。初回のみビルド数分〜十数分 |
| GitHub `ubuntu-24.04`（x86_64） | 同上（`elan-x86_64-unknown-linux-gnu`・`cvc5-Linux-x86_64-static`） | `actions/cache` 命中時 1〜2 分、空キャッシュ時は `fraktor-io/fraktory` PR #74 実績を踏まえ `timeout-minutes: 45` 確保 |

---

## 3. (b) 第 1 段：`scripts/check_pr.sh` への変更対象 Quint Verify / Lean Verify 自動組み込み設計

### 3.1 現状の 2 経路と素通り構造

`scripts/check_pr.sh` には次の 2 経路がある。

1. **Spark コンテナ経路**：`check_pr.sh:33-35` が `exec heavy-queue-remote-check --repo "$repo_root" "$@"` で Spark 上の `fraktor-rs` イメージ（`heavy-queue-remote-check/Dockerfile`）へ処理を移す。コンテナ内では `inner.sh:51` が `FRAKTOR_CHECK_PR_QUEUED=1` で `check_pr.sh` を再実行する。このイメージには Rust・Node・uv・Pekko のみが入っており、**`java`/`apalache`・`lake`/`elan`・`aeneas`/`charon`・`heavy-queue-quint-verify` は不在**。
2. **Mac ローカル経路**：`FRAKTOR_CHECK_PR_LOCAL=1` または未コミット差分によるフォールバックで `heavy-queue run -- bash scripts/check_pr.sh`（普通の札）に入る。**`heavy-queue` は普通の札の内側で `--kind apalache` や `--kind lean` を入れ子取得すると exit 2 で拒否する**（`heavy-queue-quint-verify:15`・`tools/lean/scripts/build.sh:56`）。

したがって、`check_pr.sh` の本体（`FRAKTOR_CHECK_PR_QUEUED=1` の内側）にそのまま Apalache/Lean を書くと、(a) Spark では道具不在で実行できず、(b) Mac では札の入れ子違反で落ちる。

### 3.2 素通り防止構造（ホスト側入口での 2 段オーケストレーション）

`scripts/check_pr.sh` の入口（`FRAKTOR_CHECK_PR_QUEUED` 未設定＝Mac ホスト側、札の外）で、**Rust/fast gates フェーズ**と**形式検証フェーズ**を直列にオーケストレーションする。

```text
bash scripts/check_pr.sh [--all]   (Mac ホスト側・札の外)
  │
  ├─ [Phase 1] Fast gates + Rust gates（既存の check_pr.sh 本体）
  │    ├─ Spark 可 → heavy-queue-remote-check（exec をやめ終了コードを受ける）
  │    └─ Mac 経路 → heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 ...
  │    ※ 非 0 なら即終了
  │
  ├─ [Phase 2] 変更対象 Quint Verify（札の外から実行）
  │    ├─ python3 scripts/select_formal_targets.py --kind quint [--all]
  │    ├─ 対象あり → 各仕様に対し heavy-queue-quint-verify -- <args>
  │    │    （Spark images/quint 優先、不可時は Mac heavy-queue run --kind apalache -- timeout 300）
  │    └─ 対象ありなのに heavy-queue-quint-verify 不在 → exit 2（素通り禁止）
  │
  ├─ [Phase 3] 変更対象 Lean Verify（Aeneas/Charon、札の外から実行）
  │    ├─ python3 scripts/select_formal_targets.py --kind lean [--all]
  │    ├─ 対象あり → tools/lean/scripts/build.sh lake build <targets> + sorry/公理検査
  │    │    （対象 Rust 変更時は Charon/Aeneas 再生成＋差分検査も実行）
  │    └─ 対象ありなのに tools/lean/scripts/build.sh / lake 不在 → exit 2（素通り禁止）
  │
  └─ [Phase 4] 変更対象 Veil Verify（第 3a 段で追加、札の外から実行）
       ├─ python3 scripts/select_formal_targets.py --kind veil [--all]
       └─ 対象あり → heavy-queue run --kind lean -- env PATH="<elan-bin>:$PATH" \
            ./node_modules/.bin/quint verify --backend veil ...
```

**素通り防止の機械ガード**：

- Phase 1 へ進む際に `FRAKTOR_CHECK_PR_PHASE=core` を渡し、コンテナ内（`FRAKTOR_CHECK_PR_QUEUED=1`）で Phase 2〜4 を呼ばない。逆に誰かが `FRAKTOR_CHECK_PR_QUEUED=1` を手打ちして Phase 1 だけを直接呼んだ場合、`select_formal_targets.py` が対象ありを返した時点で「ホスト側入口から形式検証フェーズを通していない」旨のエラーで **exit 2** にする（`check_workflows_check_pr.py` のスタブ試験のみ専用環境変数で切り分ける）。
- `select_formal_targets.py` は `git diff`（未コミット変更も含む）を `scripts/quint_full_frame.py`（`.qnt` と `from` 連鎖 import、および `quint-verify/*.json`）と `tools/lean/targets/<Name>.json`（対象ごとに 1 ファイル）で判定し、`--all` では全件を返す。

### 3.3 負の対照テスト（第 1 段の完了条件）

第 1 段の PR には、以下 3 件を検証する自動テスト（`scripts/check_pr_formal_gate_test.py` 等、既存 `check_fast_gates.sh` 登録対象）を必ず同梱する。

1. **壊した `.qnt`**：不変条件を壊した `.qnt` を変更差分に含めると、`check_pr.sh` の Quint Verify フェーズが非 0 で失敗し、反例を出力すること。
2. **壊した `.lean`**：`sorry` 混入または型エラーのある `.lean` を変更差分に含めると、Lean Verify フェーズが非 0 で失敗すること。
3. **道具不在時の素通り防止**：`PATH` から `heavy-queue-quint-verify` または `lake` を抜いた環境で対象ファイル変更時に実行し、skip ではなく **exit 2** で停止すること。

---

## 4. (c) CI 必須化設計（第 2a・2b・3a・3b 段）と `merge_group` / 自前 ARM64 検討

### 4.1 オーナー追加観点：`merge_group` での Quint/Lean Verify 実行要否と自前 ARM64 実行可否

`main` のマージキューは無効になった（#1244）。この節の `merge_group` の検討は記録として残し、今は当てはまらない。

#### (1) PR のみ実行・`merge_group` 省略で残る合流破損リスク

本リポジトリのブランチ保護は `strict: false`（`docs/design/merge-queue-heavy-jobs.md:136`）であり、PR 側の緑は古い `main` 上の検証結果にすぎない。`merge_group` を省略すると次の 2 PR 合流破損が `main` へ素通りする。

- **Quint 合流破損**：PR1 が共通 `.qnt`（import 元）を変更し、PR2 がそれを import する `.qnt` を追加・変更した場合、単体では両方緑でも合流後に型エラーまたは不変条件破綻が起きる（現に `function_ref.qnt` で 9 連続失敗した前例あり）。なお `quint-verify.yml` は既に `pull_request` と `merge_group` の両方で差分実行＋`Quint Verify Gate` 必須化済み。
- **Lean / Aeneas 合流破損**：PR1 が `crates/actor/domain/**` 等の証明対象 Rust 関数を変更し、PR2 が `tools/lean/**` の証明や補題を変更した場合、2 PR 合流時に Charon/Aeneas 再生成差分または `lake build` 証明破綻が起き、`main` が赤になる。

#### (2) `merge_group` 差分実行のコストと自前 Linux ARM64 実行可否（一次調査結果）

| ツール | Linux ARM64 公式バイナリ有無（一次確認） | 自前 ARM64 ランナー（`fraktor` / `fraktor-pr`）実行の前提作業 |
|---|---|---|
| **Aeneas / Charon**（`nightly-2026.12.04-bdd300b`） | **あり**：`aeneas-linux-aarch64.tar.gz`、`lean-build-aeneas-aarch64-unknown-linux-gnu.tar.gz`（`AeneasVerif/aeneas` release 確認済み） | 上記 aarch64 2 ファイルを上流の release から取得し、SHA-256 をピン留めする（x86_64 の 2 ファイルは GHCR の `ghcr.io/fraktor-io/aeneas-mirror` にミラーし、マニフェストのダイジェストもピン留めする、#3401） |
| **elan**（`v4.2.4`） | **あり**：`elan-aarch64-unknown-linux-gnu.tar.gz` | ランナーイメージまたは step で SHA-256 検証付き導入 |
| **Lean 4**（`v4.35.0`・`v4.36.0`） | **あり**：`lean-4.35.0-linux_aarch64.tar.zst`（`v4.36.0` も同様） | Mathlib の `.olean` はアーキテクチャ非依存のため `lake exe cache get` がそのまま使える見込み（要 1 回実機確認） |
| **Veil / `lean-cvc5`**（`cvc5-1.3.2`） | **あり**：`cvc5-Linux-arm64-static.zip`（`abdoo8080/cvc5` release 確認済み） | `lean-cvc5/lakefile.lean` が `clang -stdlib=libc++` で `ffi.cpp` をビルドするため、ランナーイメージに `clang`・`libc++-dev`・`unzip` を入れる |

- **差分実行時のコスト**：非変更バッチは `changes`＋`gate` のみ（計 10〜20 秒）で即通過する。変更バッチのみ `verify` が走る（`ubuntu-24.04` 直近 5 回実測の中央値は `6.7 分`、6.0〜8.1 分。自前 ARM64 は永続キャッシュ併用で同等以下を見込む）。
- **規則 C 制約**：`merge_group` は統合破損確認の核を全件自前 `fraktor` ランナーで流す運用。もし ARM64 実機検証で解決できない不具合が出て `ubuntu-24.04`（GitHub 提供ランナー）限定になった場合、規則 C との衝突を避けるため `merge_group` には載せない。

#### (3) 推奨案

- **第一推奨（ARM64 疎通確認後）**：まず自前 ARM64 ランナーで Aeneas aarch64 ミラー＋Lean 4＋Veil（`cvc5-Linux-arm64-static`）の 1 回疎通確認を実施する。動作が確認できれば、**`Lean Verify`（Aeneas＋Veil）を `quint-verify.yml` と同じく `pull_request`（`fraktor-pr`、fork は `ubuntu-24.04`）と `merge_group`（`fraktor`）の両方で差分必須化（非変更は即通過）**する。合流破損防止・規則 C 順守・GitHub 無料枠 80% 防衛の 3 要件を同時に満たせる。
- **フォールバック案（ARM64 に未解決の阻害要因が出た場合のみ）**：`Lean Verify` は `ubuntu-24.04` 限定とし、`pull_request` 必須＋`merge_group` 省略（規則 C 順守）＋`push: main` 自動実行（失敗時に `quint-net.yml` 同型で即 issue 起票）＋週次フル実行で担保する。

### 4.2 第 2a 段：`Lean Verify Gate`（Aeneas/Charon 実装検証）設計

1. **常時起動＋`changes`＋`gate` 型へ変更（`paths:` 漏れ防止）**：
   - 現行 `lean-verify.yml` の `on.pull_request.paths:`（13 件の静的列挙）を廃止し、`quint-verify.yml` と同型の `changes` → `verify`（条件付き）→ `Lean Verify Gate`（常時実行・必須チェック名）構成にする。
   - 対象の一覧は `tools/lean/targets/<Name>.json` に対象ごとに 1 ファイルで置き、Rust ソースパス・Charon `--start-from`・生成先・`lakefile.lean` ターゲットをそのファイルで管理する。`scripts/check_lean_targets.py` を `check_fast_gates.sh` に入れ、`tools/lean/targets/*.json` と `lakefile.lean`・`lean-verify.yml` の食い違いを機械的に落とす。
2. **80% 枠見積り（GitHub 提供 `ubuntu-24.04` 使用時の最悪見積り）**：
   - GitHub 無料枠上限：20 並列 × 60 分 = `1,200 スロット×分/時`、80% 目標 = `960 スロット×分/時`（`docs/design/merge-queue-heavy-jobs.md:121`）。
   - `lean-verify.yml` 直近 5 回実測：`6.0〜8.1 分`（中央値 `6.7 分`、warm cache）。
   - 差分実行なら変更 PR のみ起動（仮に 3 本/時なら約 `20 スロット×分/時`＝枠の 1.7%）。非変更 PR は `changes`＋`gate` のみ（約 `0.2 分` × 14 本/時 ≒ `3 スロット×分/時`）。さらに第一推奨の自前 ARM64 実行へ移せば GitHub 提供枠消費は fork PR のみ（ほぼ 0）になる。
3. **`push: main` と週次担保**：
   - `push: main`（対象変更時）で `refs/heads/main` の `.lake` / Aeneas キャッシュを更新し、週次 `schedule`（月曜 03:00 JST）で全ターゲットの回帰とキャッシュ延命を担保する。

### 4.3 第 2b 段：`bug-pr-mbt.yml` の全変更 PR 拡大・`--enforce` 必須化設計

現行 `bug-pr-mbt.yml` は `bug` ラベル付き issue を閉じる PR のみを対象とし、MBT 証拠ステップは `--enforce` なし（報告のみ）である。これを **機能追加・改善・バグ修正の全変更 PR** へ拡大し、`--enforce` で必須化する。

1. **適用スコープ（トリアージ変更）**：
   - 対象：`crates/*/src/**`（非テスト本番コード）、`tools/syn-check/judge/**`、`tools/ledger-domain/**` のいずれかを変更する全 PR（`pull_request` および `merge_group`）。
   - 非対象：文書・台帳・テスト専用・CI/スクリプトのみの変更 PR は軽量トリアージで即通過（`judge=false`）。
   - 経過措置：既存の `--since` 方式（`bug_pr_shift_left.py:118` と同様）で導入時刻より前に開いた PR は止めない。
2. **必須証拠（2 軸）**：
   - **軸 1（MBT / Quint）**：PR 差分で `.qnt` / fixture / MBT リプレイのいずれかを変更し PR 本文に経路を明記する（既存 `bug_pr_mbt.py --enforce` を一般化）、または明示的な対象外理由（例：既存仕様で網羅済みの純粋内部リファクタ等）を記載する。
   - **軸 2（Lean Verify：Aeneas または Veil）**：PR 差分で `tools/lean/**` または `tools/lean-veil/**` を追加・更新するか、以下の **厳格 4 類** のいずれかで PR 本文定型欄に対象外宣言を書く。
3. **Lean 対象外の厳格 4 類と PR 本文定型欄の機械検証**：
   - 定型書式（1 行 1 件、バッククォート付きパスと行番号を要求）：
     ```text
     Lean 対象外: <分類> | `<file:line>` | <理由> | 代替検証: `<テスト/仕様パス>`
     ```
   - 許可分類（オーナー裁定の固定 4 類のみ。これ以外の語句や空欄・`なし` は失敗）：
     1. `interior-mutability-concurrency`（① 内部可変性・ロック・並行・スケジューラ駆動）：代替検証は `.qnt` または MBT テストパスを要求。
     2. `io-ffi-external-adapter`（② I/O・FFI・外部環境アダプタ）：代替検証はポート契約テストまたは統合テストパスを要求。
     3. `ci-docs-non-judge-harness`（③ CI・文書・非判定器スクリプト・テストハーネスのみ）：PR 差分が非本番・非判定器であることを機械確認。
     4. `thin-delegation-no-logic-refactor`（④ 新たな判定ロジックを含まない薄い委譲・型配線・振る舞い無変更のリファクタ）：記載 `file:line` が差分内に実在し、代替検証パス（既存回帰テスト等）が存在することを要求。
   - 機械検証内容：`scripts/pr_formal_evidence.py --enforce`（`bug_pr_mbt.py` の拡張または後継）が、(a) 分類が 4 類のいずれか、(b) `file:line` がリポジトリに実在し PR 差分の変更ファイルに含まれる、(c) 代替検証パスが実在する、(d) 理由が空・`なし` でない、を検証して不備があればジョブを落とす。

### 4.4 Stage 3a / 3b: Veil Specification Verification Design (#1353 Policy)

> Note: Sections 1–4.3 above are pre-existing Japanese design prose predating the English-default `.md` convention in `AGENTS.md`. New sections below are written in English.

Under the finalized #1353 policy, implementation verification (Aeneas/Charon) runs per PR while specification verification (Veil) runs hourly on `main`. Accordingly, Veil is intentionally excluded from `pull_request`, `merge_group`, `Lean Verify Gate`, `scripts/check_pr.sh`, and self-hosted heavy-queue runners.

- **Registration schema and pre-validation (Stage 3a, `xtask veil check`)**:
  - Each registered `quint-verify/<spec>.json` may declare `"veil": {}` (full state-space model checking via `--backend veil`) or `"veil": {"proof": "tools/lean-veil/<Name>.lean", "invariants": [...]}` (model checking plus zero-`sorry` Lean kernel proof without `--trust-smt`).
  - Registration validation (`proof`/`invariants` completeness, path containment under `tools/lean-veil/`, tracked file check, reserved `invariant` identifier check, CLI option injection rejection) lives in `tools/xtask/veil-domain`, verified by Lean 4 (`tools/lean/tooling/VeilRegistration.lean`), Quint (`tools/xtask/specs/veil_registration.qnt`), and real-CLI MBT. `scripts/check_fast_gates.sh` invokes `xtask veil check` on every diff and rejects orphaned `tools/lean-veil/*.lean` files.
  - `tools/lean-veil/` is isolated from `tools/lean/` (`v4.36.0`) and pins `leanprover/lean4:v4.35.0` (required by Quint 0.35.0) in `tools/lean-veil/lean-toolchain`. `xtask veil run` rejects mismatched `lean-toolchain` or `lake` versions before running.
- **Hourly CI execution (Stage 3b, `veil-verify` job in `lean-verify.yml`)**:
  - `lean-verify.yml` defines `veil-verify` (`Veil spec checks`, `runs-on: ubuntu-24.04`, no self-hosted heavy-queue usage) as a thin wrapper around `xtask veil run`.
  - Triggers are strictly `schedule` and `workflow_dispatch` (hourly `main` runs via #1349 `Heavy Dispatch`), never `pull_request` or `merge_group`. The job starts with `xtask veil hourly` checking `GITHUB_REF` (`refs/heads/main`) and `GITHUB_EVENT_NAME` by exact byte equality.
  - `veil-verify` is kept out of `Lean Verify Gate` `needs` and `scripts/check_pr.sh`; routing, guards, and steps are structurally verified by `xtask check-workflows` (`veil_verify_structural`).
- **Ordered rollout plan across registered Quint specs (tracked in #1837)**:
  - **Pilot (this PR, #1353)**: `crates/actor-testkit/bundle/specs/interface/dead_letter_warning_subscription_contract.qnt` with `tools/lean-veil/DeadLetterWarningSubscription.lean` (zero `sorry`, no `--trust-smt`, `--backend veil` + `--proofs`).
  - **Classification rule (`--backend veil` vs `--proofs`)**:
    - Specs with bounded finite-state safety invariants or pure decision/protocol state machines target `--backend veil` + `--proofs` (Lean kernel proof under `tools/lean-veil/`).
    - Specs relying on Apalache-specific SMT/unbounded arithmetic or temporal properties start with `"veil": {}` (or remain Apalache-checked with explicit rationale) before incremental proof promotion.
  - **Ordered vertical slices (31 slices capped at ≤8 points per slice in #1837)**:
    1. **Foundation & CI gate hardening (#1870)**: enforce hourly Veil reporting and multi-spec execution order.
    2. **Actor kernel & testkit core specs** (lifecycle, supervision, timers, dead letters, actor path/address).
    3. **Stream kernel & stage specs** (graph interpreter, kill switch, backpressure, broadcast/merge hubs).
    4. **Remote, persistence, cluster & xtask workflow specs** (Artery handshake/quarantine, event sourcing/durable state, sharding/ddata, CI domain specs).
  - Each vertical slice in #1837 enumerates its exact `quint-verify/<spec>.json` files, declares whether each spec gets `"veil": {}` or `"veil": {"proof": ..., "invariants": [...]}`, and stays within the ≤8-point budget.

---

## 5. 実装ロードマップ（PR 分割順）

| 段 | 主な変更対象 | 前提条件 | 検証ゲート |
|---|---|---|---|
| **事前疎通** | 自前 ARM64 ランナーで Aeneas aarch64 ミラー＋Lean 4＋Veil (`cvc5-Linux-arm64-static`) を 1 回実測 | PR legacy-2045 窓計測完了 | 実機ログで ARM64 可否を確定 |
| **第 1 段** | `scripts/check_pr.sh`、`scripts/select_formal_targets.py`、`tools/lean/targets/*.json`、`scripts/check_pr_formal_gate_test.py` | なし（`.github/workflows/` 非変更） | 負の対照 3 件（壊した `.qnt`・壊した `.lean`・道具不在 exit 2）＋ `check_workflows_check_pr.py` |
| **第 2a 段** | `.github/workflows/lean-verify.yml`、`scripts/check_lean_targets.py`、ブランチ保護（`Lean Verify Gate` 必須化） | PR legacy-2045 計測完了＋事前疎通結果 | 変更 PR で実行・非変更 PR で即通過・`sorry` 混入で失敗 |
| **第 2b 段** | `.github/workflows/bug-pr-mbt.yml`、`scripts/bug_pr_mbt.py`（または `pr_formal_evidence.py`）の `--enforce` 必須化 | 第 2a 段完了 | 厳格 4 類と `file:line` の単体テスト＋負の対照 |
| **Stage 3a / 3b** | `tools/lean-veil/`, `quint-verify/*.json` `veil` schema, `xtask veil check\|hourly\|run`, hourly `veil-verify` job in `lean-verify.yml` (`ubuntu-24.04`, `main` only) | Stages 1–2a complete | Pilot `dead_letter_warning_subscription.qnt` with `--backend veil` / `--proofs` (0 `sorry`, no `--trust-smt`), negative controls, toolchain guard, and `check-workflows` drift tests (remaining 31 vertical slices tracked in #1837) |
