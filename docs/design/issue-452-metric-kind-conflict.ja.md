# #452 MetricsKit の種類衝突で要求側を構築する

[English](./issue-452-metric-kind-conflict.md) | 日本語

## 1. 今の形

対象は main `e3baaaf` の `crates/actor-testkit/bundle/src/metrics_kit/`。二つの差は、登録済みの種類を見ただけで衝突エラーを作る同じ分岐から生じる。

- **#352**　`metrics_kit_value.rs:298–306` の `MetricsKit::hdr_histogram` は、基底キーから `child("hdr-histogram")` を作り、その登録が異種なら302行で戻る。304行の `HdrHistogram::new` に届かないため、有効桁が6でも `hdr_histogram.rs:47–53` の `InvalidArgument` が隠れる。
- **#423**　`metrics_kit_value.rs:250,270,302` はいずれも登録済みの値を `kind_conflict` に渡す。121–134行でその値の `kind_name` が `existing` に入り、`metrics_error.rs:52–53` がその名前を Was に出す。たとえばゲージの登録先でタイマーを要求すると Was は AveragingGauge になる。

## 2. 原典の約束

Pekko v2.0.0 の参照先は `testkit/src/test/scala/org/apache/pekko/testkit/metrics/`。要求側の構築式は `MetricsKitOps.scala:38,46–47,59–66` にあり、ヒストグラムだけが末尾に `hdr-histogram` を足す。

`MetricsKit.scala:165–175` の `getOrRegister` は引数 `metric` を名前渡しで受ける。同種なら168行で既存値を返す。異種なら170–172行で衝突の例外を組み立てる途中、Was のために `metric.getClass.getSimpleName` を評価する。ここでヒストグラムを要求すると `HdrHistogram.scala:28–34` の内部の Histogram 構築まで走り、その失敗が先に呼び手へ届く。成功したときの Was は構築した値のクラス名、expected は要求した型の `ClassTag` のクラス名になる。登録するのは空きキーの173行だけである。

`MetricsKitSpec.scala:46–60,63–74` はタイマー・ゲージ・ヒストグラムの通常利用を、76–85行は登録後の更新で上限を超えたときの例外を検査する。同 Spec に異種衝突時の順序や全文を照合する例はない。以下の二つの red は上記の登録実装から期待を導く。

## 3. 直したあとの形

`MetricsKit::average_gauge`、`timed_with_known_ops`、`hdr_histogram` で、いまの `MetricsKitShared.registry` のロックを持ったまま次の順で扱う。

| 登録キーの状態 | 要求側の構築 | 呼び手に返すものと登録表への作用 |
|---|---|---|
| 同種 | 省く | 登録済みハンドルを clone して使う。ヒストグラムの新しい引数は検査しない |
| 空き | 1回 | 成功した値を従来どおり登録して使う。失敗はそのまま返し、キーは空きのまま |
| 異種 | 1回 | 失敗はそのまま返す。成功時は登録キー、既存の種類、要求した種類を持つ衝突エラーを返す。どちらも登録済みの値を保つ |

異種の枝では、それぞれ `AveragingGauge::new()`、`KnownOpsInTimespanTimer::new(ops)`、`HdrHistogram::new(highest_trackable_value, number_of_significant_value_digits, unit)?` の結果を対応する `Metric` バリアントに移す。非公開の `kind_conflict` に登録キー、登録済みの値、構築した候補、要求型名を渡す。三つのメソッドはそれぞれ固定の具体型を構築するので、`kind_name(candidate)` と要求型名は一致する。この対応を `debug_assert_eq!` で確かめる。ヒストグラムの key は照合に使った導出キーである。タイマーの衝突は `StopOnDrop` を作る前、利用者の `run` を呼ぶ前に返す。

**公開 API と表示。** `MetricsError::KindConflict { key, existing, requested }` は公開フィールドの名前・型・意味を保つ。`existing` は登録済みの種類、`requested` は要求した種類である。`Display` は Was と expected の両方に `requested` を使う。三つの固定型ではこの表示が原典の構築結果と一致する。利用者がこの列挙子を直接組み立てた場合も同じ書式になる。

#234 の所有方針に従い、候補は呼び出しのローカル変数が所有する。診断に必要なのは借用と静的な種類名だけで、候補を表へ挿入したり共有のために clone したりする必要はない。衝突を処理するための Arc やロックは追加しない。

## 4. 申し送り

**テストの書き手へ。** `metrics_kit_edge_case_test.rs` で基底キーを `MetricKey::from_string("latency")` とし、その子 `latency.hdr-histogram` に `average_gauge` を登録して3を加える。次の二例を独立に作る。どちらも衝突後の登録キーはこの子一つで、再取得したゲージに5を加えると元のハンドルから平均4が読めることまで確かめる。

| 件 | 基底キーでの要求 | red の期待 |
|---|---|---|
| #352 | `hdr_histogram(&key, 1000, 6, "ms")` | `MetricsError::InvalidArgument`。reason は `number_of_significant_value_digits must be between 0 and 5: 6` |
| #423 | `hdr_histogram(&key, 1000, 2, "ms")` | 名前付きで `MetricsError::KindConflict { ref key, existing: "AveragingGauge", requested: "HdrHistogram" }` と照合し、key は `latency.hdr-histogram`。全文は `Key: [latency.hdr-histogram] is already for different kind of metric! Was [HdrHistogram], expected [HdrHistogram]` |

旧設計の I2 は上の二例で検査する。異種の要求で構築に失敗すれば構築エラー、成功すれば衝突エラーを返し、どちらも登録を保持する。さらに同ファイルの既存の二例に、次の文字列との完全一致を加える。

- 162–181行のタイマー要求では `Key: [metrics-kit.conflict] is already for different kind of metric! Was [KnownOpsInTimespanTimer], expected [KnownOpsInTimespanTimer]`。クロージャの未実行と元のゲージの状態共有も引き続き検査する。
- 185–196行のゲージ要求では `Key: [metrics-kit.hist.hdr-histogram] is already for different kind of metric! Was [AveragingGauge], expected [AveragingGauge]`。

200–213行の同種再取得例は、不正引数でも最初の単位と計数を共有する回帰検査として使う。

**muse へ。** 三つの異種分岐に同じ評価順を適用する。空きキーの枝と同じ引数で実物を組み立て、失敗を `?` で伝播してから `kind_conflict` を呼ぶ。`existing: kind_name(existing)` を保ち、`Display` の Was と expected に `requested` を渡す。ファイル記述子群の一括登録は別の経路である。

## 5. 差の一覧

`docs/pekko-differences.md` の53行（#352、エラーの順）と93行（#423、Was）は設計時点ではともに open。本番の修正と各 red の通過を確認した段で、対応する行に #452 を記して closed にする。#452 はこの二行を束ねる根で、単独の差の行は追加しない。

## 6. 後でよい

本番修正の検証時に、Rust 独自の衝突例を補足の回帰検査として記録する。移植台帳の MetricsKitSpec の total / ported / passing は原典の5ケースに対応するため、5 / 5 / 5 を維持する。
