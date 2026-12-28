# ByteStringSpec のケースと公開 API の対応

Pekko v2.0.0 の `ByteStringSpec.scala` には `"ケース名" in {` が246件ある。#190 の249件は着手時の目安である。#290 で群1の43件、#704 で22件、#190 の続きで今の公開 API で書ける35件と、数行で足せる公開 API（`contains`、`map`、`Hash`、`ByteStringBuilder::is_empty`）を足して7件、検索と照合の公開 API を足して15件、範囲付きの `decodeString` を足して5件、コピー元の位置付きの `copyToArray` を足して5件、位置を指定した整数の読み取りを足して7件、`toArrayUnsafe` を足して1件、バイト列との等価を足して1件、`copyToBuffer` を足して4件、`ByteIterator` の読み出しを足して20件、`ByteStringBuilder` の書き込みを足して74件を移植した。最後に、`SerializationProxy` に当たる読み書きを足して直列化の7件を移植し（#68）、246件すべてがそろった。各表の行番号は原典でケースが始まる行を指す。原典の節名とケース名は既存設計の §3 にある。[原典](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala) · [7群のケース一覧](issue-190-bytestring.md#3-群ごとのケースの一覧と足す本体)

## #704 で移植した22件

`ByteString` を既存 API から作り、固定入力で断片の切り出し、配列へのコピー、値の等価性を検証する。`ByteString1` の部分配列は `from_shared_range`、`ByteString1C` の配列全体は `from_shared`、複数断片は `concat` で作る。負の件数と範囲端は、原典がゼロに丸める入力なので `usize` の `0` に対応する。空の参照同一性は、空の値との等価性、コンパクト性、非空断片が0個であることを確かめる。[既存設計 §4.2・§5.2](issue-190-bytestring.md)

| 原典の行 | 原典のケース | 公開 API |
|---|---|---|
| 373 | `ByteString1` の `drop` | `drop` |
| 390 | `ByteString1` の `dropRight` | `drop_right` |
| 407 | `ByteString1` の `take` | `take` |
| 420 | `ByteString1` の `copyToArray` | `copy_to_array` |
| 443 | `ByteString1C` の `drop` | `drop` |
| 460 | `ByteString1C` の `dropRight` | `drop_right` |
| 477 | `ByteString1C` 節の `take` | `drop`、`take`。原典がこのケースで使う値は `ByteString1` |
| 484 | `ByteString1C` の `copyToArray` | `copy_to_array` |
| 507 | 空のコレクションから空を作る | `from_iterator`、`empty`、`is_empty`、`is_compact`、`as_non_empty_byte_slices` |
| 512 | コレクションから正しいバイト列を作る | `from_iterator`、`to_vec` |
| 517 | コンパクトな値を作る | `from_iterator`、`is_compact` |
| 520 | イテレータを一度だけ取得する | `from_iterator`、`IntoIterator::into_iter` の呼び出し回数 |
| 532 | 空のイテレータを一度だけ取得する | `from_iterator`、`IntoIterator::into_iter` の呼び出し回数と507行と同じ空の検査 |
| 546 | 複数断片の `drop` | `drop` |
| 588 | 複数断片の `dropRight` | `drop_right` |
| 634 | 複数断片の `slice` | `slice` |
| 683 | 複数断片の `take` | `drop`、`take` |
| 1216 | 複数断片の `copyToArray` | `copy_to_array` |
| 1954 | 同じ内容を持つ表現間の等価性 | `PartialEq` |
| 1977 | 先頭バイトが違う値の不等価性 | `PartialEq` |
| 1992 | 末尾バイトが違う値の不等価性 | `PartialEq` |
| 2006 | 長さが違う値の不等価性 | `PartialEq` |

## 移植済みの群1（43件）

| 原典の行 | 公開 API |
|---|---|
| 2142、2143、2144、2145、2146、2149 | `concat`、`len`、`drop`、`take`、`take_right`、`drop_right` |
| 2153、2154 | `take`、`drop`、`iterator` |
| 2158、2171 | `concat`、`as_byte_slices` |
| 2187、2192、2204 | `compact`、`split_at`、`concat`、`PartialEq` |
| 2223 | `from_string`、`decode_string` |
| 2229 | `take`、`as_non_empty_byte_slices` |
| 2235 | `encode_base64`、`decode_base64` |
| 2243 | `from_iterator` |
| 2250 | `compact`、`is_compact`、`as_non_empty_byte_slices` |
| 2261、2280、2294 | `as_byte_slices`、`as_non_empty_byte_slices`。2280行の書き込み可能性は #428 の決定による環境差 |
| 2310 | `Display` |
| 2317、2323、2334、2339、2344、2349、2354 | `concat`、`get`、`head`、`tail`、`last`、`init`、`len` |
| 2360、2366、2371 | `span`、`take_while`、`drop_while` |
| 2376、2381、2386、2393 | `index_where`、`index_where_from`、`index_of`、`index_of_from` |
| 2399、2406 | `iterator().for_each(…)`、`iterator().fold(…)` |
| 2411、2417、2428、2439、2447 | `to_vec`、`slice`、`take`、`drop`、`grouped`、`copy_to_array` |

## #190 の続きで移植した174件

原典のメソッドに当たる公開 API があるケースだけを移した。別の API で代わりに確かめられても、原典のメソッドに当たる API が無いケースは移さず、未移植に残し、API を足してから移した（たとえば `lastIndexOf` を `index_of` で、範囲付きの `decodeString` を `slice(…).decode_string()` で書くことはしない）。Scala の列や反復子から受け継いだ汎用の操作（`foreach`、`toSeq`、`length`、`duplicate`、`takeWhile` など）は、群1と同じく Rust の `Iterator` の操作に対応させた。

| 原典の行 | 公開 API |
|---|---|
| 697、754、1002、1044 | `index_of`、`index_of_from`。負の開始位置は `0` |
| 2063、2067、2071、2078、2086、2091、2107、2112 | `get`（原典の `rope(i)`、`apply`）、`to_vec`、`iterator`。範囲外の `-1` は `usize::MAX`、並行読みは `std::thread::scope` |
| 2683、2709、2722、2747 | `take_right`、`get`、`copy_to_array`、`grouped` |
| 2773 | `iterator().for_each(…)` |
| 2793 | `slice`。`eq` は共有する断片の一致で確かめる |
| 2829 | `from_shared_range`。正準の空は、空との等価、コンパクト性、非空断片が0個 |
| 2030 | `Option<ByteString>` の `PartialEq`。等価は `ByteString` どうしに限るので、原典の `String`・`Int` との比較は型検査で書けない（`byte_string_value.rs` の `impl PartialEq for ByteString` だけ）。原典の `null` は `None` に置き換えた（オーナーの判断） |
| 3030、3043、3053、3058、3073、3078、3083、3088、3093、3098、3105、3110、3116、3127 | `ByteIterator` の `Iterator` の操作（`chain`、`next`、`count`、`clone`、`take_while`、`skip_while`、`position`、`index_of`、`collect`、`for_each`、`fold`、`skip`、`take`）。`likeVecIt` の `Vector` はモデルのバイト列 |
| 3422 | `ByteStringBuilder::add_all`、`append`、`result` |
| 1115、1128 | `contains`（この PR で足した） |
| 1727、1966、2037 | `Hash`（この PR で足した。表現によらず、等しい値は同じハッシュ）。`hashCode` は `DefaultHasher` の値で比べる |
| 2756 | `map`（この PR で足した） |
| 3528 | `ByteStringBuilder::is_empty`（この PR で足した） |
| 726、820、885、1141、1238、1252、1301、1357、1409、1473、1519、1595、1646、2811、2821 | 検索と照合の公開 API（続きの PR で足した）：`last_index_of`、`last_index_of_from`、`index_of_range`、`contains_slice`、`index_of_slice`、`index_of_slice_from`、`last_index_of_slice`、`last_index_of_slice_from`、`starts_with`、`starts_with_at`、`ends_with`。`-1` は `None`。原典の終端 `-1`（L821〜L933 の `lastIndexOf(elem, -1)` と L1397・L1461 の `lastIndexOfSlice(slice, -1)`、結果は `-1`）は、目的が負の終端の扱いで、終端が `usize` なので負の値を作れないことが達成の根拠。代替として、負の終端を渡す呼び出しがコンパイルできないことを `last_index_of_from`・`last_index_of_slice_from` の rustdoc の `compile_fail` の doctest で示す。2811・2821 の `Seq[Int]` は型で渡せないので、値で比べる部分を移した |
| 1861、1880、1889、1895、1907 | `decode_string_range(from, until)`（続きの PR で足した）。原典の `decodeString(charset, from, until)` で、負の `from`・`until` は `0` に丸めるので `usize` の `0` と同じ。期待値は JDK と同じ置き換えの `reference_decode_utf8` |
| 1770、1793、1805、1812、1822 | `copy_to_array_from(src_offset, dest, dest_offset, len)`（続きの PR で足した）。範囲外の位置は何も写さず `0` を返す。原典の負の `srcOffset`・`destOffset`・`len`（L1775 の `srcOffset` の `-1`、L1796・L1797・L1801、結果は `0`）は、目的が負の引数の扱いで、3つとも `usize` なので負の値を作れないことが達成の根拠。代替として、負の引数を1つずつ渡す呼び出しがコンパイルできないことを `copy_to_array_from` の rustdoc の `compile_fail` の doctest 3件で示す |
| 2541、2563、2587、2611、2623、2643、2663 | `read_short_be`・`read_short_le`・`read_int_be`・`read_int_le`・`read_long_be`・`read_long_le`（続きの PR で足した）。原典の `IndexOutOfBoundsException` は panic で、試験は呼び出しごとに `catch_unwind` で確かめる。位置の `-1` は `usize::MAX` |
| 2529 | `to_array_unsafe`（続きの PR で足した）。単一の配列全体ならその配列を共有して返す。`theSameInstanceAs` はポインタと長さの一致 |
| 2017 | `PartialEq<[u8]>`・`PartialEq<Vec<u8>>` と逆向き（続きの PR で足した）。原典の `Vector`・`List` は `Vec<u8>`・`[u8]`。`hashCode` の一致は、`DefaultHasher` で同じバイト列の `Vec<u8>` と同じ値になることで確かめる（`Hash` は長さと各バイトを順に書くので、続けて書いた値を区切りによらず同じに扱う `DefaultHasher` では一致する） |
| 3210、3222、3287、2901 | `copy_to_buffer(buffer)`・`copy_to_buffer_from(buffer, offset)`（続きの PR で足した）。原典の `ByteBuffer` の残りの容量は、書き込み先のスライスの長さで表す。2901 は2断片の値と配列全体の値を、読み取り・変換のすべてで比べる |
| 3038、3048、3067、3138、3153、3166、3174、3182、3348、3357、3367〜3412 の10件 | `ByteIterator` の `head`、`has_next`、`slice`、`span`、`copy_to_array`、`get_bytes_into`、`get_bytes`、`get_byte_string`、`as_input_stream`（`ByteIteratorInputStream`、反復子と読み取り位置を共有する）、`get_shorts`・`get_ints`・`get_longs`・`get_floats`・`get_doubles`、`get_float`・`get_double`（続きの PR で足した）。足りないときは、既存の `get_short` と同じく `None` を返して何も消費しない（原典は `NoSuchElementException`） |
| 2737、2835、2846、2856、2868、2881、2891、3439、3451、3465〜3520 の12件、3533、3542〜3593 の10件、3605〜3664 の10件、3676〜3751 の11件、3763〜3840 の11件、3852〜3903 の10件 | `ByteStringBuilder` の `put_byte`、`put_bytes`、`as_output_stream`（`ByteStringBuilderOutputStream`）、`put_short`・`put_int`・`put_long`・`put_long_part`・`put_float`・`put_double` と配列版、`len`、`size_hint`、`clear`（続きの PR で足した）。一時配列は原典の `ensureTempSize` と同じく 16 から倍々に増やし、`result` は半分を超えて使っていれば写さずに渡す（裏の配列を `Arc<Vec<u8>>` で持ち、容量いっぱいでなければ非コンパクト）。そのため `result` は `&mut self` になった。原典の `putShort(Int)` は `i16` を取る。原典のケースが渡す値（`0x0102`、`Short.MaxValue.toInt` など）はどれも `Short` に収まるので、`i16` の同じ値を渡して同じバイト列を確かめ、外した確かめは無い（`Int` を `Short` に切り詰める役は呼び手に移る）。L2743 の `sizeHint(-1)` は、目的が負の大きさの扱いで、`usize` なので負の値を作れないことが達成の根拠。代替として、`size_hint(-1)` がコンパイルできないことを `size_hint` の rustdoc の `compile_fail` の doctest で示す |

## #68 で移植した直列化の7件

原典のメソッドに当たる公開 API が無かったケースは、群ごとに API を足して移した（オーナーの判断 2026-12-06）。API の形は原典から決めた。原典が `-1` や `null` で「無い」を表すものは `Option`、原典が例外を投げる前提条件の違反（範囲外）は panic（試験は呼び出しごとに `catch_unwind` で確かめる）、位置と長さは `usize`。反復子の `NoSuchElementException` は、既存の `get_short` と同じく `None` を返して何も消費しない。最後に残った Java 直列化の7件は、下のとおり #68 で移した。

オーナーの判断（2026-12-06）に従い、7件は除外せず、原典の `serialize`・`deserialize`（L92–L103）を、`SerializationProxy`（`actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2150-2163`）に当たる `to_serialized_bytes`・`from_serialized_bytes` に置き換えた。書く中身は原典と同じで、表現の印1バイトの後に、断片ごとの長さ（32ビットのビッグエンディアン）とバイト列が続く。`ObjectOutputStream` が付ける外側の形は作らない。`ByteString` のメッセージ用の直列化器（連続したバイト列だけを書く）とは別のものである。

| 原典の行 | 移し方 |
|---|---|
| 2462、2468、2497 | 往復した値の等価性 |
| 2475、2486 | 原典は、出力にクラス名 `ByteString1C` が無いことで `SerializationProxy` を通ったことを確かめる。Rust にクラス記述子は無いので、出力の全体が `ByteString1C` の印・長さ・バイト列に等しいことを確かめる。あわせて往復した値の等価性 |
| 2506、2515 | 往復した値の等価性と、断片が2つのままであること。2515 は断片の長さ 2 と 3 も |

表現の印、断片の数と長さ、空の断片の扱いの判定は `fraktor-actor-domain` の `bytes` にあり、`tools/lean/product/ByteStringProxy/` で全入力について証明した。契約は `crates/actor/kernel/specs/interface/byte_string_serialization_proxy_contract.qnt` にあり、実物の `ByteString` で再生する。断片の後に余ったバイトは、原典と同じく読まない。

配列全体を持つ `ByteString1` は、`ByteString` の型が1つなので `ByteString1C` と区別できず、`ByteString1C` の印で書く。読み戻した値は、原典でもどちらも `isCompact` である。