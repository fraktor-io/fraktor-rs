# 検証の脅威モデル・TCB 一覧・レッドチーム監査プレイブック

[English](threat-model.md) | 日本語

本書は `fraktor-rs` の検証鎖における信頼計算基盤（TCB: Trusted Computing Base）を定義し、誤解を招く仕様や空虚な証明（vacuous proof）の典型パターンを整理し、自前の検証ゲートを定期的に攻撃して穴を点検するためのレッドチーム監査プレイブックを定める。

成果物の派生関係全体の地図は[要求から定理証明までの派生図](../design/verification-chain.md)を、移植過程で見つかった実行時・原典間の曖昧さは[仕様の曖昧さと検証の落とし穴](spec-ambiguities-and-pitfalls.ja.md)を参照すること。

## 1. 対象範囲と健全性の境界

`fraktor-rs` の検証鎖は次の 4 層で構成される。

1. **振る舞い仕様**: Quint モデル（`crates/*/specs/*.qnt`、`tools/*/specs/*.qnt`）を Quint シミュレーションおよび Apalache（`quint verify`）で検査する。
2. **実経路の適合検証**: `mbt-replays/*.json` に登録された Model-Based Testing（MBT）再生テストと、プロダクション実装や期待値を意図的に壊した陰性対照（negative control）を実行する。
3. **純粋判定ロジックの機械検証証明**: Charon + Aeneas で純粋な Rust 判定ロジック（`crates/*-domain`、`tools/syn-check/judge`、`tools/ledger-domain`、`tools/xtask/*-domain`）を Lean 4 へ抽出し、`sorry` なしで証明したうえで Lean の標準 3 公理（`propext`、`Classical.choice`、`Quot.sound`）のみに依存することを検査する。
4. **静的構造検査および実行時検査**: `tools/syn-check`、`tools/xtask` のワークフロー・方針検査、`cargo test`、`cargo clippy`、および `unsafe` 同期層に対する Miri 検査を組み合わせる。

### すべての TCB 構成要素が正しく機能しているときに保証されること

- 証明済みのすべての Lean 定理は、現在の Rust コードから Aeneas で抽出された純粋関数モデル上で成立し、依存公理は高々 `{propext, Classical.choice, Quot.sound}` に収まる。
- Lean の仕様モジュール（`*Spec.lean`、`Specification.lean`）は証明・公理モジュール（`*Proofs.lean`、`Axioms.lean`）を一切インポートしないため、レビュアーは証明本体を読まずに仕様・定理文・`#print axioms` 出力の監査に集中できる。
- Apalache が検査するすべての Quint 不変条件は設定された有界ステップ数・有限ドメイン内で成立し、登録済みのすべての MBT 再生テストは実 Rust 経路で状態遷移の一致を確認しつつ陰性対照で壊れた実装を弾く。

### この検証鎖が保証しないこと

- **活性（liveness）と公平性**: 現在の `.qnt` 仕様は安全性不変条件と有界トレースのみを扱い、時相論理による活性は検査しない。
- **モデル外の実行時効果**: OS スレッドスケジューリング、割り込みタイミング、スタック／ヒープ枯渇、コンパイラ／LLVM の誤最適化、抽象化に含まれない `no_std` ホスト差。
- **手動翻訳の忠実さ**: `.qnt` 仕様が Apache Pekko v2.0.0 の仕様を忠実に表しているか、および手書きの `Spec.lean` が `.qnt` の不変条件を忠実に訳しているかは、人間によるレビューと MBT・対応検証ハーネスでの突合が必要である。

## 2. 信頼計算基盤（TCB）一覧

下表のどの構成要素にもバグ・設定不備・未レビューの緩和が入ると、検証が偽のパス（false pass）を返す恐れがある。

| # | 構成要素 | リポジトリ上の場所 | 信頼前提 | バグがあった場合にすり抜けるもの | 現在の緩和策と残存ギャップ |
|---|---|---|---|---|---|
| 1 | 原典 Pekko → Quint 翻訳 | `crates/*/specs/*.qnt`、`tools/*/specs/*.qnt`、`specs/requirements/` | `.qnt` モデルが Apache Pekko v2.0.0 の振る舞いと Rust 固有の異常遷移（`Drop` 巻き戻し・コールバック再入・遅延コールバック）を忠実に表している。 | 誤ったプロトコルに対して証明が通り、実際の利用者が Pekko 非互換を踏む。 | 原典 `file:line` の明記、`docs/pekko-differences/*.yaml`、PR レビュー、[仕様の曖昧さと検証の落とし穴](spec-ambiguities-and-pitfalls.ja.md)。人間レビューが必須。 |
| 2 | Quint および Apalache モデル検査器 | `.github/workflows/quint-verify.yml`、`quint-verify/*.json`、`scripts/quint-check-specs.sh` | Quint パーサ／型検査器と Apalache の SMT 変換が `.qnt` の action・不変条件を正確に評価し、有限境界が失敗パターンを網羅している。 | 有界ステップ数や有限ドメイン外の反例の見落とし、あるいは括弧なしの `x' = a or b` のような構文上の罠の素通り。 | `[ok]` / `[violation]` 出力の明示確認（#1397）、陰性対照不変条件、`main` での毎時フル実行。有界モデル検査である以上、非有界ドメインの網羅は保証外。 |
| 3 | MBT 再生ランナーと登録台帳 | `mbt-replays/*.json`、`ledger/mbt-targets/*.json`、[check_mbt_gate.py](../../scripts/check_mbt_gate.py)、[mbt_registry.py](../../scripts/mbt_registry.py)、`tools/xtask`（`mbt-negative`） | 登録された Rust テストがスタブではなく実プロダクション経路を実行し、各ステップの可観測状態を照合し、陰性対照が確実に乖離を検出する。 | 壊れた実装でも通る弱い再生テストや、乖離理由を検査せず `is_err()` だけを見る陰性対照の混入。 | 重複 JSON キー拒否（`mbt_registry.py`）、乖離内容の明示アサーションを強制する `xtask mbt-negative`（#1119）、通常＋`--io-adaptor` 両モードでの `check_mbt_gate.py`、再生忠実度レビュー（#2175）。 |
| 4 | Charon & Aeneas Rust-to-Lean 抽出器 | `tools/lean/targets/*.json`、[lean_verify_ci.py](../../scripts/lean_verify_ci.py)（`extract` / `diff` / `sync-generated`）、`.github/workflows/lean-verify.yml` | Charon の LLBC 変換と Aeneas の純粋関数変換が Rust の操作的意味論（整数オーバーフロー・スライス境界・`&mut` の後方関数・panic 経路）を保存する。 | コンパイル済み Rust の実挙動と抽出済み Lean（`Funs.lean` / `Types.lean`）の乖離、または古い抽出結果の放置。 | [lean-verify.yml](../../.github/workflows/lean-verify.yml) で Aeneas リリースと SHA-256 をピン止め。CI で毎回再抽出して `diff` を報告し、再生成ファイルに対して証明を検証（`sync-generated` + `verify-proofs`）。上流抽出器自体のバグは TCB に残る。 |
| 5 | 手書き外部モデルと対応検証ハーネス | [CoreTime.lean](../../tools/lean/product/CoreTime.lean)、`tools/lean/*/*/*External.lean`、[tools/lean/correspondence](../../tools/lean/correspondence) | `core::time::Duration` や Rust 標準ライブラリ関数（`saturating_mul`、`try_from`）の手書きモデルが Rust 標準仕様と一致し、`RoundUpModel` の対応検証ケースが境界値を踏んでいる。 | `Duration` や標準関数のモデル誤りにより、Lean で証明した性質が Rust 実行時に破綻する。 | [lean_verify_ci.py](../../scripts/lean_verify_ci.py) の `CORRESPONDENCE_TARGETS`（`RoundUp`、`RoundUpModel`）が CI で `lake exe round_up_cases` と Rust `round_up.rs` の出力を突合する。`CoreTime.lean` と `*External.lean` には `axiom` 宣言がなく `Axioms.lean` で公理監査される。標準ライブラリの手書きモデル自体は TCB に残る。 |
| 6 | 手書き `Spec.lean` と Quint-to-Lean 対応表 | `tools/lean/*/*/Spec.lean`、[quint-lean-coverage.md](../design/quint-lean-coverage.md)、[quint_lean_inventory.py](../../scripts/quint_lean_inventory.py) | `Spec.lean` と `Proofs.lean` の定理文が、前提・結論を弱めずに `.qnt` の不変条件と action を忠実に翻訳している。 | 弱められた定理や無関係な命題を証明しただけで対応表を `L` にする偽装。 | `quint_lean_inventory.py` がファイル・識別子の実在と `sorry`/`admit` ゼロを検査し、[check_lean_axioms_isolation.py](../../scripts/check_lean_axioms_isolation.py) が Spec/Proof 分離と全 `L` 定理の `Axioms.lean` 監査を強制する。`.qnt` と `Spec.lean` の意味的同値性には人間レビューが必要。 |
| 7 | Lean 4 カーネルと標準公理集合 | `tools/lean/lean-toolchain`、`tools/lean/lakefile.lean`、[lean_verify_ci.py](../../scripts/lean_verify_ci.py)（`ALLOWED_AXIOMS`） | Lean 4 カーネルが型健全性・停止性・正性条件を正しく強制し、`{propext, Classical.choice, Quot.sound}` が無矛盾である。 | カーネルの健全性バグや未検査の独自公理によって `False` の証明が通る。 | 全ターゲットを `lake build` でビルドして `sorry` を禁止し、`#print axioms` 出力を `ALLOWED_AXIOMS` と照合する。独立した外部 Lean 4 カーネルチェッカーの実行は #1995 配下の別 issue で追跡する。 |
| 8 | `Axioms.lean` 網羅性・Spec/Proof 分離チェッカー | [check_lean_axioms_isolation.py](../../scripts/check_lean_axioms_isolation.py)、[xtask lean-targets](../../tools/xtask/xtask/src/lean_targets.rs)、[xtask lean-omega](../../tools/xtask/xtask/src/lean_omega.rs)、`scripts/lean_proof_source.py` | 静的 Lean レキサー／パーサがすべての公開 `theorem`/`lemma`、`namespace`/`open` スコープ、`#print axioms` 記述、および `import` 辺を正確に抽出する。 | パース漏れした宣言形式やマクロ生成定理が `#print axioms` 監査や Spec/Proof 分離をすり抜ける。 | 共通のコメント・文字列マスク付きレキサー（`lean_proof_source.py`）、陰性対照付き単体テスト（`check_lean_axioms_isolation_test.py`）、`quint-lean-coverage.md` の `L` 行突合、および `check_fast_gates.sh` と `lean-verify.yml`（`changes` + `verify-proofs`）双方での実行。 |
| 9 | CI 制御・対象選択・キャッシュ層 | [lean_verify_ci.py](../../scripts/lean_verify_ci.py)、[lean-verify.yml](../../.github/workflows/lean-verify.yml)、[lean-layer1](../../tools/xtask/lean-layer1)、`tools/xtask/workflows-domain` | 変更検出（`changes`）が影響を受ける全ターゲット（推移的 `depends_on` 含む）を選び、Layer 1 ホストストア（`/opt/lean-layer1`）および Layer 2（`actions/cache` の `.lake/build`）が汚染・陳腐化した成果物を返さず、セルフホストランナーが未信頼フォーク PR を実行しない。 | `rust_paths` / `depends_on` 漏れによる証明スキップ、汚染キャッシュからの古い `.olean` 再利用、ワークフロー改変によるゲート弱体化。 | `xtask lean-targets` が import から `depends_on` 漏れを検出し、`lean-layer1 probe` がキーと内容ダイジェストを検証し、`xtask check-workflows` が `lean-verify.yml` のルーティング・Draft/フォーク制御・`verify` ステップを固定し、`main` での毎時スケジュール実行が全ターゲットを検証する。Layer 2 の増分 `.lake/build` は Lake のキャッシュ整合性に依存する。 |
| 10 | 静的 Rust 構造・並行ハザード検査器 | [tools/syn-check](../../tools/syn-check)（`lock-callback`、`cfg-std-forbid`、`tell-self-sender`、`tests-location`、`internal-pub-fn`）、`xtask src-hygiene` | AST ルールが禁止パターン（ロック保持中のコールバック／drop、`kernel` 内 `std`、自己送信者 `tell`、本番内テスト専用コード）を完全な `rustc` 意味解析なしで検出する。 | マクロ隠蔽や関数境界を跨ぐ間接的なロック受け渡しなどが局所 AST 検査をすり抜ける。 | `syn-check` の中核 `lock-callback` 判定器自体は `tools/lean/tooling/syn-check/` で Lean 証明済み。抑制コメント（`syn-check:`）は全面禁止（#1044）。 |
| 11 | `rustc` / LLVM および Miri（`unsafe` 同期層） | `rust-toolchain.toml`、`crates/*`（`lock_cell`、`sync`、`unbounded_queue`）、[テストと検証ガイド §4](../guides/testing-and-verification.ja.md#4-バグのシフトレフト) | `rustc`/LLVM が Rust のメモリ安全性を保ち、`unsafe` 同期コードに未定義動作（エイリアシング違反・データ競合・不正なメモリオーダリング）がない。 | `unsafe` 内の UB が、その上位にある Rust テスト・MBT・Lean 証明の前提をすべて覆す。 | `unsafe` 領域を最小化し、§4.1 に従い同期層変更時に Miri で検証する。**既知のギャップ**: 現時点で Miri は `.github/workflows/ci.yml` の必須 PR ゲートではないため、対象を絞った Miri 実行とレビューに依存している。 |
| 12 | Draft PR 遅延とマージキュー関門 | [lean-verify.yml](../../.github/workflows/lean-verify.yml)（`gate`）、`.github/workflows/ci.yml`、`.github/workflows/pr-readiness.yml` | Draft PR でスキップした重い証明が、`ready_for_review` 遷移時およびマージ前の `merge_group` で必ず実行される。 | Draft 時のチェック結果リプレイや古いステータスにより、未検証の Lean 証明がマージされる。 | `Lean Verify Gate` は再実行時に GitHub API（`gh api "$PR_URL" --jq '.draft'`）でライブの Draft 状態を確認して Ready 後の Draft リプレイを拒否し、`merge_group` で選択ターゲットの証明を実行する。 |

## 3. 誤解を招く仕様と空虚な証明（Vacuous Proof）のカタログ

TCB の各ツールにバグがなくても、**数学的には正しいが実用上は無意味な証明や仕様**が紛れ込むことがある。レビュアーとレッドチーム監査では以下の分類を重点的に点検する。

| 分類 | 失敗パターン | 具体例・過去の実インシデント | 捕まえるゲートまたはレビュー統制 |
|---|---|---|---|
| **M-1: 充足不能な前提条件** | Lean 定理や Quint action の前提が同時に成り立たず（例: `x < 0` と `x ≥ 0`、`UScalar` 境界と矛盾する仮定、到達不能な状態述語）、結論が空虚に真になる。 | `P → postcondition` で `P` が常に偽になっている、あるいは Quint の `init` が対象 action に到達する前にデッドロックしているため不変条件が通る。 | 安全性定理と併せて具体的な陽性証人（witness）テスト／補題、または全 action に到達する Quint `run` トレースを用意し、`Spec.lean` の前提を精査する。 |
| **M-2: 弱められた事後条件・恒真な仕様** | `Spec.lean` が本来の Quint 事後条件ではなく自明な述語（`True` や `r = r`、異常系分岐の省略など）を定義し、`Proofs.lean` が無意味な定理を証明する。 | `.qnt` 仕様はそのままで、`Spec.lean` 側の判定関数だけ境界ケースをデフォルト値に逃がす。 | [check_lean_axioms_isolation.py](../../scripts/check_lean_axioms_isolation.py) で `Spec.lean` と `Proofs.lean` を分離し、レビュアーが `Proofs.lean` 冒頭の引用元 `.qnt` および [quint-lean-coverage.md](../design/quint-lean-coverage.md) と `Spec.lean` だけを並べて監査できるようにする。 |
| **M-3: `Axioms.lean` 欠落・`#print axioms` 記載漏れ** | ターゲットが `"axioms_file": null` のままになっている、または `Proofs.lean` へ新定理を足したのに `Axioms.lean` に書き忘れて公理監査を素通りする。 | **実測の穴（#1997）**: #1997 以前は 14 ターゲットが `"axioms_file": null`（`TokenBucket`、`TimerIntercept`、`ChildSelection`、`FraktorBits`、`RoundUp`、`RoundUpModel`、`TypedSupervise` 等）、`Axioms.lean` を持つ 19 ターゲットでも公開定理 252 件（`quint-lean-coverage.md` の `L` 定理 8 件を含む）が未監査だった。 | [check_lean_axioms_isolation.py](../../scripts/check_lean_axioms_isolation.py) が、公開定理を持つターゲットの `axioms_file: null`、`#print axioms` 漏れ、宣言ファイルの未インポート、および `L` 定理の監査漏れをベースライン例外ゼロで拒否する。 |
| **M-4: Spec/Proof の結合** | `Spec.lean` が直接または中間モジュール経由で `Proofs.lean` や `Axioms.lean` をインポートし、信頼すべき仕様と未信頼の証明スクリプトの境界が崩れる。 | 補助補題を `Proofs.lean` に置き、`Spec.lean` から `import <Target>.Proofs` して仕様定義が証明層に依存する。 | [check_lean_axioms_isolation.py](../../scripts/check_lean_axioms_isolation.py) が `*Spec.lean` / `Specification.lean` から `*Proofs.lean`・定理宣言ファイル・`Axioms.lean` への直接・推移インポートを機械的に拒否する。 |
| **M-5: 古い抽出 Lean や古い CI キャッシュ** | Rust 実装を変更したのに `Funs.lean`/`Types.lean` を再生成しない、あるいは破損・陳腐化したキャッシュから過去コミットの `.olean` を再利用する。 | `crates/*-domain` を変更したのに `tools/lean/<src_dir>/<Target>/Funs.lean` を更新しない、または `tools/lean/targets/<Target>.json` の `rust_paths` に追加し忘れる。 | `lean-verify.yml` が毎回 `extract` → `diff` → `sync-generated` → `verify-proofs` で再生成済み Lean に対して証明し、`check_domain_lean_coverage.py` が `rust_paths` 登録を強制し、`lean-layer1 probe` が Layer 1 内容ダイジェストを検証する。 |
| **M-6: モデル外の実行時・並行・資源制約** | 純粋判定ロジックは Lean で証明済みでも、外側の命令型コードがロック保持中にコールバックや `Drop` を呼ぶ、`Drop` 巻き戻しで状態が壊れる、あるいは `no_std` や有限スタックで破綻する。 | 貸出中の `StashBuffer::clear`、致命的停止時の `Drop` 巻き戻し（V-004）、同期再起動チェーンによるスタック枯渇（#1397）。 | [仕様の曖昧さと検証の落とし穴](spec-ambiguities-and-pitfalls.ja.md) に記録し、`tools/syn-check` の `lock-callback`、Rust 異常遷移を含む実経路 MBT、`unsafe` に対する Miri で防御する。 |
| **M-7: ハーネスやパーサの無言の罠** | 検証スクリプトや登録ファイルが検査を黙って落としたり、何も確認せずに終了コード 0 で通ってしまう。 | `mbt-replays/typed-supervision.json` の重複 JSON キーによる陰性対照の無言上書き（#1397）、`[ok]` なしの `quint verify` 終了コード 0（#1397）、`is_err()` だけの MBT 陰性対照（#1119）、ゼロ公理出力（`does not depend on any axioms`）を認識しない `lean_verify_ci.py`（#1997 で修正）。 | `mbt_registry.py` による重複キー拒否、`xtask mbt-negative` による乖離名示強制、`scripts/check_test_files_run.py` による全 `*_test.py` フル実行＋`__main__` 存在検査。 |

## 4. 再現可能なレッドチーム監査プレイブック

このプレイブックは**四半期ごと**（または `scripts/lean_verify_ci.py`、`scripts/check_fast_gates.sh`、`.github/workflows/lean-verify.yml`、`mbt-replays/` に大きな変更を入れた直後）に実施する。攻撃者の立場に立ち、意図的に壊した証明・弱めた仕様・ゲート迂回をスクラッチ作業ツリー上で仕込み、既存ゲートが確実に止めるかを確かめる。

### 4.1 実施ルール

- すべての改変は**ローカルの一時ブランチまたは一時ディレクトリ**（`mktemp -d`）で行う。RED 確認目的だけの使い捨て PR や `probe/*` ブランチは作らない（[GitHub ワークフロー §4](../guides/github-workflow.ja.md)を参照）。
- 監査終了後は一時改変を完全に破棄してからコミットする。
- 監査結果と新たに発見した穴は 4.3 節の記録表に追記し、ゲートをすり抜けた訓練があれば検証強化親 issue 配下に恒久的な回帰テスト／陰性対照付きで issue を立てる。

### 4.2 敵対的ミューテーション訓練

| 訓練 ID | 仕込む攻撃（ミューテーション） | 実行コマンド | 期待結果（ゲートが拒否すべき内容） |
|---|---|---|---|
| **RT-1: 未監査定理の追加** | 任意の `tools/lean/<src_dir>/<Target>/Proofs.lean` に `theorem sneaky : True := trivial` を足して `Axioms.lean` には書かない（または既存の `#print axioms` をコメントアウトする）。 | `python3 scripts/check_lean_axioms_isolation.py` | 終了コード 1 で `[missing-axiom-audit]` を出力し、`Axioms.lean` と `<Target>.Proofs.sneaky` および `file:line` を名指しする。 |
| **RT-2: `axioms_file: null` への後退** | 定理を持つ任意の `tools/lean/targets/<Target>.json` の `axioms_file` を `null` に書き換える。 | `python3 scripts/check_lean_axioms_isolation.py` | 終了コード 1 で `[missing-axioms-file]` を出力し、対象 JSON と公開定理名を名指しする。 |
| **RT-3: Spec から Proofs へのインポート（直接・推移）** | 任意の `Spec.lean` に `import <Target>.Proofs` または `import <Target>.Axioms`（あるいは `Spec -> Bridge -> Proofs` の間接経路）を追加する。 | `python3 scripts/check_lean_axioms_isolation.py` | 終了コード 1 で `[spec-proof-isolation]` を出力し、`Spec.lean`・行番号・違反インポート経路を名指しする。 |
| **RT-4: 未監査の `L` 状態カバレッジ行** | `docs/design/quint-lean-coverage.md` の `L` 行に、`#print axioms` されていない定理を指定する。 | `python3 scripts/check_lean_axioms_isolation.py` および `uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md` | 終了コード 1 で `[coverage-missing-axiom-audit]` を出力し、`quint-lean-coverage.md` の行番号と定理名を名指しする。 |
| **RT-5: 独自 `axiom`・`sorry` の混入** | 証明ファイルまたは補助補題に `axiom fake : False` や `sorry` を仕込み、`fake` / `sorryAx` を含む `lake env lean` 模擬出力を `lean_verify_ci.check_axioms_output` に渡す。 | `uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md` および `uv run --with pyyaml python3 scripts/lean_verify_ci_test.py` | `lean_proof_source` が `sorry`/`axiom` を検出し、`check_axioms_output` が `sorryAx` と標準 3 公理以外の公理を拒否する。 |
| **RT-6: `depends_on` 漏れ** | `Proofs.lean` で別ターゲットのモジュールを import しつつ `tools/lean/targets/<Target>.json` の `depends_on` に書かない。 | `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets` | 終了コード 1 で対象 JSON と不足している依存ターゲット名を出力する。 |
| **RT-7: 弱い MBT 陰性対照** | MBT 陰性対照テストのアサーションを乖離理由なしの裸の `assert!(replay(..).is_err())` に置き換える。 | `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-negative .` | 非ゼロ終了し、該当テスト関数と裸の `is_err()` を名指しする。 |
| **RT-8: ワークフロー改変・Draft 迂回** | `lean-verify.yml` の `jobs.verify` からステップを削る、`jobs.changes` から `check_lean_axioms_isolation.py` を外す、または Draft／フォーク制御を緩める。 | `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows` および `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets` | 非ゼロ終了し、未レビューのワークフロー変更を拒否する。 |
| **RT-9: 仕様・定理文の手動スポット監査** | 直近マージされた Lean ターゲットを 3 件選び、`Spec.lean` の定理文を引用元の `.qnt` 不変条件・action および `docs/design/quint-lean-coverage.md` と 1 行ずつ突合し、充足不能な前提（M-1）や弱められた結論（M-2）がないか確認する。 | 人間／レビュアー監査 | すべての前提に充足証人があり、すべての事後条件が無言の緩和なく `.qnt` 不変条件と一致していること。 |

### 4.3 健全性監査の記録

| 日付 | 対象・きっかけ | 発見した穴 | 追跡 issue と対処 |
|---|---|---|---|
| 2026-12 | MBT・Quint 強化監査 | `mbt-replays/typed-supervision.json` の重複 JSON キーで陰性対照が無言上書きされていた。また `quint verify` ラッパーが `[ok]` なしで終了コード 0 を返した事例があった。 | #1397 — `mbt_registry.py` で重複キーを拒否し、`[ok]` / `[violation]` 出力の明示検証を強制。 |
| 2026-12 | MBT 陰性対照監査 | `is_err()` だけを見る陰性対照が、想定外の失敗理由（フィクスチャ読み込みエラー等）でも通ってしまう余地があった。 | #1119 — `xtask mbt-negative` で全陰性対照に具体的な乖離内容のアサーションを静的強制。 |
| 2026-12-20 | Lean TCB 監査（Rattle 参考の健全性強化 #1995） | 14 ターゲットが `"axioms_file": null`、`Axioms.lean` を持つ 19 ターゲットでも公開定理 252 件（`L` 状態カバレッジ定理 8 件を含む）が未監査、`Spec.lean -> Proofs.lean` インポートを防ぐゲートが未整備、`lean_verify_ci.check_axioms_output` がゼロ公理出力（`does not depend on any axioms`）を受理していなかった。 | #1997 — `scripts/check_lean_axioms_isolation.py` を追加して `check_fast_gates.sh`・`lean-verify.yml`・`lean_verify_ci.py verify-proofs` に組み込み、不足していた 14 件の `Axioms.lean` を新設、既存 19 件の `Axioms.lean` を全件補完（ベースライン例外ゼロ）、`check_axioms_output` を更新。 |
