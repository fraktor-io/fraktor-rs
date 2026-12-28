# Lean による形式検証の試行

[English](./lean-pilot.md) | 日本語

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

Rust の純粋な計算から Lean 4 の定義を生成し、性質を証明できるかを試した。手間と得られた保証を測り、Lean による検証の対象を選ぶ材料にした。並行と actor の寿命は Quint と MBT で検証する。

## 結果の要約

- `Bits::ceiling_power_of_two` と `Bits::power_of_two_exponent`（`crates/actor/kernel/src/kernel/collections/frequency_sketch/bits.rs`）は、Charon と Aeneas を通すと、手で書いた外部の模型なしで 49 行の Lean になった。
- 性質を2つ証明した（`Proofs.lean`、104 行）。使った公理は Lean の標準の3つ（`propext`、`Classical.choice`、`Quot.sound`）だけである。
- 試作の CI は1回約6分だった。`Bits` の抽出と変換は Charon と Aeneas を合わせて10秒以内で、残りの大半は Lean のライブラリの取得とビルドだった。
- Rust の式を同値に書き換えると、再生成の差分の検査がそれを捉えた。証明の直しは、2回とも10行前後で済んだ。
- `round_up` の抽出で残った `Duration` など7件の `axiom` を手書きの模型で置き換え、性質を証明した。

## 試作の候補

割り当て・並行・外部の状態のない計算を探し、kernel から次の5件を候補に挙げた。

| # | 関数 | 不変条件の候補 | 過去の bug と issue | 既存の試験（proptest は使っていない。乱数の性質の試験は自前の SplitMix64 で書く） | 道具で扱える見込み |
|---|---|---|---|---|---|
| 1 | `Bits::ceiling_power_of_two`、`power_of_two_exponent` | `1 ≤ v ≤ 2^30` なら結果は2の冪で `v ≤ r < 2v`。`power_of_two_exponent` はどの入力でも桁あふれで panic しない | 移植は legacy-177。容量が0以下の扱いは legacy-205 の後に決めた | `bits_test.rs` の試験4件。うち `bits_follow_their_definitions` は、境界値11件と、固定 seed の SplitMix64 で作った20,000件の入力を元の定義と比べる性質の試験。スケッチ全体の MBT（`frequency_sketch_mbt_test.rs`） | **実測で通った。** 使う演算（`wrapping_sub`、`leading_zeros`、`wrapping_shl`、`as`）は全部 Aeneas の標準の模型にある |
| 2 | `round_up`、`wheel_deadline_for_ticks`、`fixed_rate_next_deadline` | 関数ごとに分ける。`round_up`：`delay` か `tick` が0なら `delay` をそのまま返す。それ以外では結果は `tick` の倍数で `delay ≤ r < delay + tick`、あふれたら `Duration::MAX`。`wheel_deadline_for_ticks`：`ticks` か `tick` が0なら `at`、それ以外は起点からの tick の境界、あふれたら `None`。`fixed_rate_next_deadline`：`delay < tick` なら `now` に正の遅延を足した期限（tick の倍数とは限らない）。`delay ≥ tick` では、残りの遅延（`delay - drift` を 1ns 以上に切り上げた値）が1 tick 以上なら tick の境界、1 tick 未満なら `now`。どちらでも、計算か期限があふれたら `None` | legacy-777（受信タイムアウトと FSM タイマーの期限を tick に揃える。legacy-526、legacy-587、legacy-588） | `round_up_test.rs` の試験4件（固定の入力の表。乱数の試験はない）。tick を扱う MBT は `fsm_timing.qnt` と `executor_timer_deadline.qnt` にあるが、`round_up` の式を直接表すかは確かめていない（仕様の中の `tick` の grep での判断） | 抽出は通った。`Duration` の型と `MAX`・`new`・`is_zero`・`as_nanos`、`u128::saturating_mul`、`u64::try_from(u128)` の7件が `axiom` で残る |
| 3 | `TokenBucket::offer` | どの入力でも `0 ≤ available_tokens ≤ capacity`（原典と違えて `saturating_add` にした箇所が守るもの） | 移植は legacy-188 | `token_bucket.qnt` と `token_bucket_mbt_test.rs`、`token_bucket_value_test.rs`。後者の `the_state_stays_within_the_invariants_for_random_offers` は、64 の seed で乱数の `offer` を流して不変条件を確かめる性質の試験 | `&mut self` と時計の trait `Clock` を抽出できた。`Duration` と `Duration::as_nanos` が `axiom` として残った |
| 4 | `CounterMatrix::locate`、`new` の mask の計算 | `column < row_width`、`slot + bits ≤ 64` | legacy-177（深さ0で行を作らない直し 76d8d22） | `fast_frequency_sketch_test.rs` と上の MBT | 未試行。`Vec` を持つ構造体なので、`locate` だけを起点にする必要がある |
| 5 | `WheelState` の添字の式（`(future_tick as usize) & wheel_mask`） | `wheel_size` が2の冪なら添字は `wheel_size` 未満。tick の wrapping の算術 | legacy-610、legacy-777、legacy-938 | `wheel_state_test.rs` | 未試行。構造体が `Arc<TaskHolder>` と `VecDeque` を持つので、式を純粋な関数として切り出さない限り抽出は重い |

外したもの：`IdAllocator` は critical section を使い、外部の状態を持つ。`pattern::retry` は非同期で、算術を持たない。

## 試作で調べた Rust の機能

- `no_std` の crate はそのまま通った。`charon cargo --preset=aeneas --start-from=<パス>` で、起点の項目とそこから参照される項目だけを訳す。crate 全体（linkme、spin、portable-atomic を含む）が Charon の nightly で build できればよい。lint は `--rustc-arg=--cap-lints=warn` で落とさない。
- 起点は関数ごとに書く。構造体のパス（`...::bits::Bits`）だけを渡すと、メソッドは訳されなかった（実測）。
- crate を通さず、`#[path]` で対象のファイルだけを読み込む小さな lib を `charon rustc` に渡す形でも、同じ定義が出た（実測）。対象が crate の他の部分に依存しないときの逃げ道になる。
- 整数の桁あふれは Rust の意味どおりになる。`+`・`-` などの演算は失敗しうる関数（`Result`）になり、証明で「あふれない」ことを示す義務が出る。`wrapping_*` は失敗しない関数になる。
- trait と generics：README は、generic な型を可変参照で具体化すること（`Self` を含む）を扱えないと書く。それ以外の trait と generics の扱いは、この試作では確かめていない。標準ライブラリの型で模型がないもの（`core::time::Duration` など）は `axiom` になった（実測）。Aeneas は `FunsExternal.lean` などに手で模型を書いて置き換える仕組みを持つ。
- unsafe と並行は扱えない（README）。
- ループは Aeneas の README（タグの版）によれば、入れ子のループの中の `return` と外側のループへの `break`・`continue` を扱えない。ループを再帰関数にするかは `-loops-to-rec` と `-loops-no-rec` で選べる。既定の訳し方と停止性の扱いは確かめていない。試作の対象にはループがない。

## 試作の結果

最初の試作では、`Bits` の3つのメソッドから Lean を生成し、差分の検査と証明を試した。`round_up` は抽出まで行った。

### run

| run | ブランチの状態 | 結果 |
|---|---|---|
| [47472973721](https://github.com/fraktor-io/fraktor-rs/actions/runs/47472973721) | main と同じ `bits.rs`。抽出から証明まで | 成功 |
| [47473514909](https://github.com/fraktor-io/fraktor-rs/actions/runs/47473514909) | `bits.rs` の式を同値に書き換えた直後 | 差分の検査で失敗（狙いどおり） |
| [47473711238](https://github.com/fraktor-io/fraktor-rs/actions/runs/47473711238) | 生成物と証明を書き換えに合わせた | 成功 |
| [47474320762](https://github.com/fraktor-io/fraktor-rs/actions/runs/47474320762) | `bits.rs` を main と同じ式に戻した（ブランチの先端 6137e56） | 成功 |

### 量

| もの | 量 |
|---|---|
| 対象の Rust | 3関数、本体は合わせて4行 |
| 生成された Lean（`Bits`） | 49 行（うち定義は3つ） |
| 生成された Lean（`round_up`、参考） | 112 行、`axiom` 7件 |
| 証明（`Proofs.lean`） | 104 行。補題5つと定理2つ |
| 手で書いた外部の模型 | なし |

### 時間（run 47474320762）

| 段 | 秒 |
|---|---|
| Aeneas と Charon の取得 | 6 |
| Charon の toolchain の導入 | 20 |
| Charon（`Bits`） | 7 |
| Charon（`round_up`） | 4 |
| Aeneas（2つ合わせて） | 2 |
| Mathlib の cache の取得 | 75 |
| `lake build` | 231 |
| job 全体 | 351（5分51秒） |

`lake build` の大半は、Aeneas の Lean ライブラリの 229 モジュールの build だった。試作の CI ではリリースのビルド済みアーカイブが使われなかった。手元（macOS）ではアーカイブが使われ、`lake build` は5秒で終わった。原因は調べていない。

### 得られた保証

`Proofs.lean` が示すことは次の2つである。

- `ceiling_spec`：`1 ≤ v ≤ 2^30` を満たすすべての `i32` の `v` で、`ceiling_power_of_two v` は失敗せずに値 `r` を返す。`r` は2の冪で、`v ≤ r < 2v` を満たす。既存の `bits_test.rs` は、境界値11件と生成した20,000件の入力を元の定義と比べる。この証明は範囲の 2^30 個の入力すべてを覆う。
- `exponent_spec`：すべての `i32` の `v` で、`power_of_two_exponent v` は桁あふれで失敗せず、`32 - leading_zeros(v.wrapping_sub(1))` を返す（`i32::MIN` でも減算はあふれず、ビット列で計算する）。Rust の `32 - x as i32` は debug build であふれると panic するので、この定理は panic しないことの証明になる。

仮定のまま残るもの：

- Charon と Aeneas の翻訳が Rust の意味を保つこと。
- Aeneas の標準の模型（`leading_zeros` を `Nat.log` で定めた定義など）が Rust の実装と合うこと。模型の側には具体値の `#guard` がある。
- Charon が使う nightly の rustc の MIR が、repo の stable の rustc と同じ意味を持つこと。抽出は host（x86_64 Linux）の target で行った。
- `is_power_of_two` と、範囲の外（`v ≤ 0`、`v > 2^30`）の振る舞いには、性質を証明していない。範囲の外の値は doc comment に書いてあるが、証明はしていない。

### 手間

- 道具の下調べと workflow の用意：成功に至るまでに CI の run が2回要った。1回目は、構造体のパスを起点にしてメソッドが訳されず、Aeneas が `-print-unknown-externals` を付けると例外で落ちた（Aeneas の不具合と見られる）。2回目は、ブランチに置いた生成物が手元の仮の抽出のものだったので、差分の検査で落ちた。作業時間は計っていない（未測）。
- 最初の証明：手元の `lake env lean` で11回ほど直して通した。作業時間は計っていない（未測）。公理の確認（`#print axioms`）は最終版の証明（ブランチの先端）で行った。

### Rust を変えたときの追従

ブランチだけで、`ceiling_power_of_two` のシフト量の式を同値に書き換えて測った。時間は、生成物の差し替えから証明の build が通るまでの、エージェント（Claude）の作業時間である。人の作業時間ではない。

| 回 | Rust の変更 | 生成物の差分 | 証明の直し | build の試行と時間 |
|---|---|---|---|---|
| 1 | `0_u32.wrapping_sub(leading_zeros)` を `32 - leading_zeros` に | 1行。`lift (wrapping_sub ...)` が失敗しうる `32#u32 - leading_zeros` になった | 10 行追加、14 行削除。あふれないことの義務が増えた | 3回、約1分 |
| 2 | main の式に戻す | 1行 | 9 行追加、1 行削除 | 4回、約1分 |

1回目の直しで、シフト量の性質を Rust の式から切り離した補題（`shift_nat`）に移した。2回目は、その補題に Rust の式をつなぐ数行を書くだけで済んだ。証明を Rust の式の形から離しておくと、追従は軽くなる。

再生成の差分の検査は、Rust の変更を2回とも捉えた。Rust の変更が証明に届いたかを人が気にしなくても、CI が知らせる。

生成物には Rust の行番号（`Source: ... lines 50:2-53:3`）が入る。コメントの追加で行番号がずれたときも、生成物に差分が出る。

## 比較の案：Lean の手書きのモデルと対応の試験

Charon と Aeneas を使わず、Lean で関数のモデルを手で書き、性質を証明する。Rust との対応は、同じ入力で値を比べる試験で確かめる（たとえば、Lean で計算した入力と出力の表を Rust の単体試験が読む）。

- 良い点：nightly の rustc と Charon が要らない。`Duration` のように模型のない型も、Lean の側で自由に表せる。CI では Lean だけを build すればよい。
- 悪い点：Rust とモデルの対応は、試験した入力でしか確かめられない。Rust を変えてもモデルを直し忘れれば、証明は通ったまま古くなる。モデルと Rust の2つを保守する。

## 広げるかを判断する測り方

対象を1つ足すたびに、次を記録する。

| 測るもの | 記録の仕方 |
|---|---|
| 外部の模型の量 | 生成物の `axiom` の数と、置き換えに書いた Lean の行数 |
| 証明の量 | 証明の行数を、対象の Rust の行数と並べる |
| CI の時間 | workflow の各ステップの実行時間 |
| 得られた保証 | 定理が覆う入力の範囲と、既存の試験が見る入力の数 |
| 追従の手間 | 生成物の定義に差分が出た PR の数と、証明を直した行数 |
| 見つけたもの | 証明の途中で見つけた bug、または doc comment と実装の食い違いの数 |

## `round_up` の試行

`round_up`（本体 14 行）を、同じ作業ブランチで2つの案で試した。

- **Aeneas の案**：Charon と Aeneas で生成した Lean に、`axiom` 7件の模型を手で書いて置き換え、性質を証明する。
- **手書きのモデルの案**。Lean で `round_up` を自然数のモデルとして手で書き、性質を証明する。`tools/lean/correspondence/` の実行ファイルは、Lean が出す入力に対して Rust の `round_up` を呼び、結果を Lean の期待値と比べる。

最後の run は [47484639670](https://github.com/fraktor-io/fraktor-rs/actions/runs/47484639670)（ブランチの先端 [0489fa5](https://github.com/fraktor-io/fraktor-rs/tree/0489fa506563b4637f432cff8e439a47dae0df28)、6分28秒）である。ブランチの `crates/` は main と同じに戻してある。

### 置き換えた模型

`-split-files` で Aeneas を流すと、模型のない項目が `TypesExternal_Template.lean` と `FunsExternal_Template.lean` に `axiom` として出る。これを手書きの `TypesExternal.lean`（10 行）と `FunsExternal.lean`（42 行）で置き換えた。Rust の文書に書かれた振る舞いから書いた。

| axiom | 模型 |
|---|---|
| `core::time::Duration` | 秒（`u64`）と、1秒未満のナノ秒（`u32`、10^9 未満）の構造体 |
| `Duration::is_zero`、`Duration::as_nanos` | 秒とナノ秒から計算する。`as_nanos` は `u128` に収まることを証明して返す |
| `Duration::new` | ナノ秒が 10^9 以上なら秒へ繰り上げ、秒があふれたら panic（`fail`） |
| `Duration::MAX` | `u64::MAX` 秒と 999,999,999 ナノ秒 |
| `u128::saturating_mul` | `min(u128::MAX, x * y)` |
| `u64::try_from(u128)` | Aeneas の既存の `core.num.tryFromUScalar` をそのまま使う |

`div_ceil` と `u128` の割り算・剰余・型変換は、Aeneas の標準の模型にあった。

### 証明した性質

`RoundUp/Proofs.lean`（73 行。補題2つと定理1つ）の `round_up_spec` は、すべての `Duration` の組 `(delay, tick)` について次を示す。

- `round_up` は panic しない。
- `delay` か `tick` が0なら、`delay` をそのまま返す。
- どちらも0でなく、`q = ⌈delay / tick⌉ * tick` が `Duration` に収まるなら、結果は `q` で、`tick` の倍数、`delay ≤ r < delay + tick` を満たす。
- `q` が `Duration` に収まらないなら、結果は `Duration::MAX` になる。

使った公理は標準の3つだけである。仮定のまま残るのは、`Bits` の仮定に加え、上の `Duration` と `saturating_mul` の模型が Rust の標準ライブラリと合うことである。

### 2つの案の比較

「広げるかを判断する測り方」の項目で並べる。

| 測るもの | Aeneas の案 | 手書きのモデルの案 |
|---|---|---|
| 外部の模型の量 | `axiom` 7件。置き換えに 52 行（`TypesExternal` 10、`FunsExternal` 42） | なし。モデルが `Duration` を自然数のナノ秒で表す |
| 証明の量 | 73 行。対象の Rust は 14 行。生成された Lean は 84 行（`Funs` 60、`Types` 24） | モデルと性質2つと入力の表の生成で 47 行。Rust の側の比べる bin が 32 行 |
| CI の時間 | Charon 3〜4 秒、Aeneas 1 秒未満。証明の build は `Bits` と合わせた `lake build` に含まれる（166〜254 秒、大半は Aeneas のライブラリの再 build） | Lean の build（Mathlib も Aeneas も使わない、5 job）と表の生成と Rust の build と比較で 11 秒 |
| 得られた保証 | すべての `Duration` の組で上の性質。Rust の式から生成した定義に対する証明 | モデルについては、すべての入力で性質を証明した。Rust とモデルが一致するのは、比べた 2,099 件の入力（境界と固定 seed の疑似乱数）だけ |
| 追従の手間（同値な書き換え） | `saturating_mul` を `checked_mul(...).unwrap_or(u128::MAX)` に書き換えた。生成物は3行増え1行減った。`saturating_mul` の模型（6 行）が要らなくなった。証明は 12 行増え3行減った。約1分（エージェントの作業時間）。戻すときは履歴から復元し、約40秒 | 直しは要らなかった。対応の試験はそのまま通った（run [47481445960](https://github.com/fraktor-io/fraktor-rs/actions/runs/47481445960)） |
| 見つけたもの（入れた不具合） | `div_ceil` を切り捨ての `/` に変えると、再生成した Lean に対する証明が3か所で落ちた（run [47483960176](https://github.com/fraktor-io/fraktor-rs/actions/runs/47483960176)） | 同じ不具合で、2,099 件のうち 1,979 件が食い違った（同じ run） |
| 手間（最初の試作） | 模型と証明を手元で12回ほど直して通した。作業時間は計っていない（未測） | モデルと証明は1回で通った（約1分）。表の入力が `Duration` の範囲を超えて1回落ち、範囲を絞った |

試作の途中で、本番の不具合は見つからなかった。手書きのモデルの案で1回落ちたのは、表の入力が `Duration` の範囲（約 1.8 × 10^28 ナノ秒）を超え、Rust の側の変換があふれたためで、比べる道具の誤りだった。

### workflow の直し

`round_up` の試作で、証明は再生成した Lean に対して確かめる形に変えた。ブランチに置いた生成物との差分の検査は、失敗にせず警告だけにした。これで、行番号だけがずれる変更（コメントの追加など）では落ちず、定義が変わって証明が成り立たなくなったときだけ落ちる。入れた不具合の run は、この形で証明が落ちることを示している。

## Aeneas と手書きのモデルの使い分け

標準ライブラリの型を使わない整数の計算（`Bits` のようなもの）は、Aeneas の案で模型なしに全入力の保証が取れる。標準ライブラリの型が中心の計算では、Aeneas の案は模型の手間（`round_up` で 52 行）が掛かる。証明は、Rust の式から生成した定義の性質を全入力について示す。

対応試験は、`RoundUpModel.lean` の自然数モデルと Rust の `round_up` が、試験に使った入力で同じ結果を返すことを確かめる。Aeneas の証明を Rust に適用するには、`CoreTime.lean` の `Duration` 模型が Rust の標準ライブラリの振る舞いと一致するという前提を別途確かめる必要がある。

## 本番の CI

Lean Verify は PR で、変更されたファイルをもとに `tools/lean/targets/<Name>.json`（対象ごとに 1 ファイル）から検証対象を選ぶ。手動実行と `main` の 1 時間ごとの schedule では全対象を検証する。PR では、main の必須チェック `Lean Verify Gate` が結果を判定する。 [.github/workflows/lean-verify.yml](../../.github/workflows/lean-verify.yml)

Charon と Aeneas で再生成した Lean に対して証明を検査する。コミット済みの生成物との差分は警告として報告する。`RoundUp` または `RoundUpModel` が対象に含まれるときは、手書きのモデルと Rust の対応も確かめる。

### Aeneas の更新手順

フォークからの PR は x86_64（amd64）の GitHub ホストランナーで実行し、公開の GHCR パッケージ [`ghcr.io/fraktor-io/aeneas-mirror`](https://github.com/orgs/fraktor-io/packages/container/package/aeneas-mirror) からアーカイブを取得する。ARM64（`aarch64`、`arm64`）の Spark ランナーは、アーカイブが必要なときに `AeneasVerif/aeneas` の上流リリースを参照する。

| Linux のアーキテクチャ | リリースのファイル名 | SHA-256 を設定する変数 |
|---|---|---|
| x86_64 | `aeneas-linux-x86_64.tar.gz` | `AENEAS_SHA256` |
| x86_64 | `lean-build-aeneas-x86_64-unknown-linux-gnu.tar.gz` | `AENEAS_LEAN_BUILD_SHA256` |
| ARM64 | `aeneas-linux-aarch64.tar.gz` | `AENEAS_SHA256_ARM64` |
| ARM64 | `lean-build-aeneas-aarch64-unknown-linux-gnu.tar.gz` | `AENEAS_LEAN_BUILD_SHA256_ARM64` |

1. 更新する上流タグを選び、表の4ファイルを取得する。`sha256sum`（macOS では `shasum -a 256`）で各ファイルの SHA-256 を計算し、上流リリースに記録されたダイジェストと照合する。 [Aeneas のリリース一覧](https://github.com/AeneasVerif/aeneas/releases)
2. x86_64 の2ファイルを変更せずに、1つの OCI イメージマニフェストのレイヤーとして `ghcr.io/fraktor-io/aeneas-mirror:<上流タグ>` へ push する。各レイヤーの `org.opencontainers.image.title` アノテーションには上流のファイル名を設定する。各レイヤーのダイジェストが上流の SHA-256 と一致することと、パッケージが公開されていることを確認し、マニフェストのダイジェストを控える。
3. `.github/workflows/lean-verify.yml` の `AENEAS_RELEASE_TAG` に上流タグを設定し、表の4変数を同じリリースの SHA-256 に、`AENEAS_GHCR_MANIFEST_DIGEST` を控えたダイジェストに更新する。`lean-clean-check.yml` も同じ値を読む。CI はマニフェストをタグではなくこのダイジェストで取得する。
4. `aeneas-linux-*.tar.gz` に同梱された Charon を使う。アーカイブ内の `rust-toolchain` が指定する Rust nightly に `rustc-dev`、`rust-src`、`llvm-tools` を入れる。Aeneas が要求する Lean や Mathlib のバージョンが変わるときは、`tools/lean/lean-toolchain` と `tools/lean/lake-manifest.json` を合わせる。
5. 更新した設定で Lean Verify を実行し、再生成した Lean に対する証明が通ることを確認する。

[`scripts/fetch_aeneas_release.py`](../../scripts/fetch_aeneas_release.py) は、アーカイブを展開する前に対象アーキテクチャの2ファイルの SHA-256 を検証する。x86_64 では、その前にマニフェストのダイジェストと、マニフェストに載る2つのレイヤーのダイジェストも検証する。キャッシュキーにはアーキテクチャと `AENEAS_RELEASE_TAG` が入る。アーカイブのキーには対応する2つの SHA-256 が、Lean の依存パッケージとビルドのキーには `lean-toolchain` と `lake-manifest.json` のハッシュが入る。

Spark のイメージにバイナリと依存パッケージがそろい、Aeneas のタグと Lean のツールチェーンが設定と一致するときは、その環境を再利用する。タグやツールチェーンが変わると、対応するイメージが用意されるまでアーカイブで検証する。

ローカルで検証するときは、実行するマシン向けの Aeneas を `tools/lean/.aeneas` に用意する。Charon、Aeneas、Lake は `tools/lean/scripts/build.sh` を通して実行する。リポジトリのルートで `bash tools/lean/scripts/build.sh lake build` を実行すると証明をビルドできる。 [Lean のローカル実行時の計算資源保護](../guides/lean-aeneas.ja.md#6-ローカル実行時の計算資源保護)

## `TokenBucket::offer` の試行

`TokenBucket::offer`（本体 45 行）を Lean Verify に加え、`token_bucket.qnt` の不変条件に対応する定理を証明した。得られた保証を MBT と比べた。

### Aeneas が扱えたもの

- **`&mut self`**：Aeneas は `offer` を、元の `self` を受け取り、戻り値と更新後の `self` の組を返す純粋な関数に訳した（`offer : Clock C → TokenBucket C → I64 → Result (I64 × TokenBucket C)`）。手で書き足したものはない。#50 以降、負のコストの `assert!` は `massert (cost >= 0#i64)` に訳される。
- **時計の trait `Clock`（`Send + Sync` を親に持つ）**：`monotonic` を持つ構造体 `Clock C` になり、`offer` の引数として明示的に渡される。`Send` と `Sync` は消えた。`C` は型の引数になった。証明は、時計の実装を問わず、任意の `Clock C` について成り立つ。
- **外部の模型**：`axiom` は `Duration` と `Duration::as_nanos` の2件だけだった。`round_up` の模型を `CoreTime.lean` に切り出し、両方で使う。新しく書いた模型はない。

### 証明した性質

`TokenBucket/Proofs.lean`（359 行）の定理は次の4つである。使った公理は標準の3つだけである。

| 定理 | 示すこと | `token_bucket.qnt` の対応 |
|---|---|---|
| `offer_negative` | `cost < 0` なら、時計を読む前に `assertionFailure` で失敗する（Rust の panic、#50） | （仕様の外。Rust の単体試験の範囲） |
| `offer_keeps_state` | `0 < period`、`0 ≤ available ≤ capacity`、`0 ≤ cost` のとき、時計がどんな値を返しても（時刻の差が `i64` で一回りしても）、`offer` は panic せず、後でも `0 ≤ available ≤ capacity` が成り立つ。`capacity` と `period` は変わらない | `availableWithinCapacity` |
| `offer_step` | 一回りがないとき（呼び出し側が `last_update` より前に offer しない、経過時間・`2 * period`・`cost * period`・`now + cost * period` が `i64` に収まる）、`offer` は `offerWith("none", cost)` の遷移そのものになる。経過時間を `e`、到着後の数を `A = min(available + e / period, capacity)` とすると、`cost ≤ A` なら delay 0・`available = A - cost`・`last_update = last_update + (e / period) * period`。そうでなければ delay `(cost - A) * period - e % period`・`available = 0`・`last_update = last_update + (e / period + cost - A) * period` | `offerWith("none", cost)` |
| `offer_qnt_invariants` | `offer_step` から、`lastRemaining = cost - A` として4つの不変条件を導く | `availableWithinCapacity`、`lastUpdateOnGrid`、`delayNonNegative`、`delayIsEarliest` |

`offer_keeps_state` は、1回の offer で不変条件が保たれることを示す。`init` の後の状態（`available = capacity`）は前提を満たすので、何回 offer しても成り立つ。

最初の版では、`lastUpdateOnGrid` を一回りを含めて「`2^64` を法として period の整数倍だけ動く」と述べていた。レビューで、period が奇数ならどの値どうしもこの関係を満たすので、意味がないと指摘された。`delayIsEarliest` も、残りの数 `r` を存在量化していたので弱かった。直した版では、一回りのない範囲で `offer` の遷移を等式で示し、`lastRemaining` を実際の残りの数に結びつけた。一回りを含む範囲で示すのは、`availableWithinCapacity` と panic しないことだけである。

### MBT との比較

| 測るもの | Lean（Aeneas の案） | MBT（`token_bucket.qnt` と `token_bucket_mbt_test.rs`） |
|---|---|---|
| 入力の範囲 | `capacity`・`period`・`cost`・状態・時計の値は、`i64` のすべて。delay の性質は一回りしない範囲に限る | `Capacity = 5`、`Period = 3`、開始時刻3通り、`cost` は 0〜12、時間の進みは 0〜20 |
| 時間の一回り | `availableWithinCapacity` と panic しないことは、一回りを含めて示した。遷移の等式と残りの3つの不変条件は、一回りのない範囲に限る | 仕様は時刻を上限のない整数で表し、一回りは扱わない（Rust の単体試験が受け持つ） |
| 呼び出しの列 | 1回の offer についての性質。列には帰納法で延びる | `init`・時間の進み・offer の列を生成し、Rust で再生する |
| 負の対照 | 証明が落ちることで示す（`round_up` で確かめた形） | 仕様の壊した版（`naive`・`extra`・`nocap`）を Rust の再生が退ける |
| 見つけたもの | なし | なし |

Lean は、1回の offer の算術を全入力で押さえる。MBT は、呼び出しの列と、本物の時計を通した結合を押さえる。重なる性質は `availableWithinCapacity`、`lastUpdateOnGrid`、`delayNonNegative`、`delayIsEarliest` の4つで、Lean はこれらを MBT より広い入力で示した。MBT を Lean で置き換えるのではなく、両方を残すのがよい。

### 量と手間

| もの | 量 |
|---|---|
| 生成された Lean | `Funs` 100 行、`Types` 57 行 |
| 新しく書いた模型 | なし（`CoreTime.lean` 37 行を `round_up` と共有） |
| 証明 | 359 行。補題5つ（`saturating_add` の値、範囲の中の `bmod`、商の範囲、offer の後半の2つ）と定理4つ |
| 手間 | 最初の版は手元の `lake env lean` で15回ほど直して約6分、レビューの指摘を受けた書き直しは約2分で通した（エージェントの作業時間） |
| CI の時間 | `Bits`・`round_up`・`TokenBucket` を合わせて2分23秒（run [47494996540](https://github.com/fraktor-io/fraktor-rs/actions/runs/47494996540)、cache が当たった run）。cache の無い初回は5分40秒だった（legacy-1199 の run [47490560066](https://github.com/fraktor-io/fraktor-rs/actions/runs/47490560066)） |

Aeneas の `saturating_add` には値の補題がなかったので、`sat_add_val` を書いた。

Refs legacy-1148
