# 要求から定理証明までの派生図

fraktor-rs の検証で、どの成果物が何から作られ、どこで合流し、どの検査が食い違いを捕まえるかを1枚にまとめる。担当とレビューの共通の地図として使う。

## 図

実線の箱は鎖の段、点線の枠は鎖の段ではないもの（横の関門・脇のレーン・証明の外）を表す。

```mermaid
flowchart TB
  subgraph REQ["要求から仕様への鎖"]
    direction LR
    SRS["SRS と EARS<br/>意図のマスター"] --> GHK["Gherkin<br/>受け入れの具体例"] --> QNT["Quint<br/>振る舞いのマスター"]
  end

  subgraph BRANCH["Quint からの分岐"]
    direction LR
    QV["Quint Verify<br/>横の関門"]
    MBT["MBT のトレース<br/>実装へ再生する"]
    THM["Lean の定理の文<br/>不変条件と遷移関係"]
  end

  subgraph IMPL["実装からの鎖"]
    direction LR
    RS["Rust の実装<br/>Plain Old Rust Struct と<br/>ドメインプリミティブ、#amp;mut self"] --> CH["Charon<br/>LLBC へ抽出"] --> AE["Aeneas<br/>Lean の純粋関数モデル"]
  end

  QNT -.->|検査| QV
  QNT --> MBT
  QNT --> THM
  MBT -->|再生して状態を比べる| RS

  MAP["Quint の不変条件と<br/>Lean の定理の対応表"]
  ABS["抽象化の関数<br/>Rust の状態と Quint の状態の対応"]
  QNT --- MAP --- THM

  PROOF["Lean の定理証明<br/>定理の文と実装モデルの合流"]
  THM --> PROOF
  AE --> PROOF
  ABS --> PROOF

  subgraph SIDE["脇のレーン"]
    direction LR
    DP["ドメインプリミティブの定義"]
    PBT["PBT<br/>生の入力とパースの境界"]
  end
  DP -->|コンストラクタ| RS
  DP -->|述語| PROOF
  PBT -.->|性質を確かめる| RS

  subgraph OUT["証明の外（Lean に来ない）"]
    direction LR
    LIVE["時相性質（活性）と並行<br/>Quint と MBT の受け持ち<br/>活性の検査は未整備"]
    EFF["内部可変性・IO・並行<br/>実装の鎖に入れない"]
  end
  QNT -.-> LIVE

  classDef master stroke:#2563eb,stroke-width:2px
  classDef gate stroke-dasharray:5 5
  classDef proof fill:#2563eb,stroke:#2563eb,color:#fff
  class SRS,QNT master
  class QV,DP,PBT,LIVE,EFF gate
  class PROOF proof
  style SIDE stroke-dasharray:5 5
  style OUT stroke-dasharray:5 5
```

## 箱と今のファイル

パスは main にあるものだけを書く。無い箱は「未作成」とする。

| 箱 | 今の fraktor-rs のファイル・仕組み | 誰が何から作るか | どの検査で食い違いを捕まえるか |
|---|---|---|---|
| SRS と EARS | `specs/requirements/` に要求仕様・EARS を配置（一部機能は引き続き原典 Pekko v2.0.0 の Spec が代わり）。トレーサビリティ検査は `tools/requirements-trace/` と `.github/workflows/requirements-trace.yml` | 要求の担当が意図から範囲と要求の一文を書く | `tools/requirements-trace/requirements_trace.py`（`.github/workflows/requirements-trace.yml`）と原典 Spec 台帳の検査 |
| Gherkin | `specs/requirements/` 配下の `.feature`（未整備領域は原典 Pekko v2.0.0 の Spec が代わり）。移植の進み具合は `ledger/nodes.yaml` | 移植の担当が、原典の Spec のケースを Rust の試験に写す | `ledger/tools/report_ledger_1to1.py` などの台帳の検査と、写した試験そのもの |
| Quint | `crates/*/specs/*.qnt`（ほかに設計用の6本が `docs/design/specs/` と `docs/design/issue-333/` にある） | 仕様の担当が、原典の振る舞いと bug の issue から書く | Quint Verify と MBT |
| Quint Verify | `.github/workflows/quint-verify.yml`、`scripts/quint-check-specs.sh`、`quint-verify/` | CI が `.qnt` と `quint-verify/` の登録から流す | 仕様の中の矛盾。`quint-verify/` に登録した不変条件の破れと、`.qnt` の run の失敗 |
| MBT のトレース | `crates/*/src/**/*_mbt_test.rs`、`crates/*/tests/**/*_mbt_test.rs`、`mbt-replays/`、`ledger/mbt-targets/`、`scripts/quint_fixtures/` | Quint が生成した操作列を、MBT の試験が Rust へ再生する | 再生した Rust の状態と Quint の状態の不一致。bug の PR では `.github/workflows/bug-pr-mbt.yml` が MBT の有無を判定して報告する |
| Lean の定理の文 | `tools/lean/*/Proofs.lean`・`tools/lean/*/Spec.lean` の定理（`FraktorBits`・`RoundUp`・`TokenBucket`・`RestartHistory`・`ChildSelection`・`syn-check`・`ledger-domain`） | 証明の担当が、Quint の不変条件と遷移関係を命題に訳す | Lean の定理証明 |
| Quint の不変条件と Lean の定理の対応表 | `docs/design/quint-lean-coverage.md`（各 `tools/lean/*/Proofs.lean` 冒頭の対応注釈と同期） | 証明の担当が、`.qnt` の不変条件・action と定理名を 1 対 1 で結ぶ | `scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md`（`scripts/check_fast_gates.sh` で記載エントリの実在・形式・重複・`sorry` ゼロを検査。未登録の並行追加 PR は落とさず `--report`/`--strict-unregistered` で棚卸しする） |
| Rust の実装 | `crates/*/src/`（純粋判定は `crates/fraktor-actor-kernel-domain`・`tools/syn-check/judge`・`tools/ledger-domain` へ切り出し） | 実装の担当が、Quint と原典に合わせて書く | MBT、PBT、Lean の定理証明 |
| Charon | `.github/workflows/lean-verify.yml` の Charon の段 | CI が Rust から LLBC を抽出する | 抽出の失敗（扱えない Rust の機能） |
| Aeneas | `.github/workflows/lean-verify.yml` の Aeneas の段。生成物は `tools/lean/FraktorBits/`・`RoundUp/`・`TokenBucket/`・`RestartHistory/`・`ChildSelection/`・`syn-check/`・`ledger-domain/` | CI が LLBC から Lean を生成する | 置いてある Lean と再生成した Lean の `diff`、および再生成した Lean に対する証明の失敗 |
| 抽象化の関数 | MBT の側では `State::from_driver` が Rust の状態を Quint の状態に写す（例：`crates/fraktor-actor-kernel/src/kernel/token_bucket/token_bucket_mbt_test.rs`）。Lean 側では各 `Spec.lean` / `Proofs.lean` で対応づける | 証明の担当が、Aeneas のモデルの状態から Quint の状態への写像として書く | Lean の定理証明 |
| Lean の定理証明 | `tools/lean/`（`tools/lean/lakefile.lean`・`tools/lean/scripts/build.sh`）、`.github/workflows/lean-verify.yml`。試行経過は `docs/design/lean-pilot.md` | 証明の担当が、定理の文と Aeneas のモデルから証明を書く | `lake build` の失敗と `sorry` の残り（どちらも `.github/workflows/lean-verify.yml` が落とす） |
| ドメインプリミティブの定義 | `ledger/domain-primitives/`（1 プリミティブ 1 JSON で Rust 型パス・制約・Lean 述語・対応定理を記録。`actor-path-uid.json`・`actor-system-name.json`・`address.json` から開始） | 定義から、Rust のコンストラクタと Lean の述語・対応定理を紐づけて台帳に登録する | `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- domain-primitives check`（`scripts/check_fast_gates.sh` で毎回の差分に実行し、Rust 型・Lean 述語・対応定理の実在を検査。判定は `domain-primitives-domain`・`tools/lean/DomainPrimitives.lean`・`tools/xtask/specs/domain_primitives.qnt`。コンストラクタと述語の同値性証明およびドリフト検査は #1379 で追加） |
| PBT | Gen は未作成。`crates/` には、固定の seed の SplitMix64 で入力を作る性質の試験だけがある（例：`crates/fraktor-actor-kernel/src/kernel/frequency_sketch/bits_test.rs`、`crates/fraktor-actor-kernel/src/kernel/token_bucket/token_bucket_value_test.rs`） | 試験の担当が、生の入力とパースの境界の性質を書く | 性質の試験の失敗 |
| 時相性質（活性）と並行 | 今の `crates/*/specs/*.qnt` に `temporal` の性質は無い。順序と並行は、状態の不変条件と MBT の再生で見ている | 仕様の担当が Quint に書く | 今は無い。不変条件は安全性しか見ず、有限長の MBT の再生では活性を示せない。Lean には持ち込まない |
| 内部可変性・IO・並行 | 証明の外。実装の鎖の入口に入れない | （作らない） | MBT と通常の試験 |

## 分担の決まり

- Lean に来るのは不変条件と遷移関係だけである。時相性質（活性）と並行は Quint と MBT の受け持ちとする。ただし今、活性を捕まえる検査は無い。
- 内部可変性・IO・並行は証明の外に置く（オーナー 2026-12-06）。実装の鎖の入口はドメインモデルと値オブジェクトにする。
- PBT は Quint のトレース生成とは別物である。証明もモデルも覆わない性質を受け持つ。
- `tools/lean/correspondence/` は、手書きの模型 `tools/lean/RoundUpModel.lean` と Rust の `crates/fraktor-actor-kernel/src/kernel/scheduler/round_up.rs` を同じ入力で比べる。`RoundUp` と `RoundUpModel` の定理自体は `CoreTime.lean` によりカスタム公理なしで `Axioms.lean` 監査され、手書き `Duration` / `RoundUpModel` モデルの忠実さは `correspondence/` の出力比較で補う。
- 検証鎖全体の信頼計算基盤（TCB）・誤解を招く仕様の分類・定期レッドチーム監査手順は[検証の脅威モデル・TCB 一覧・レッドチーム監査プレイブック](../verification/threat-model.md)を参照する。
