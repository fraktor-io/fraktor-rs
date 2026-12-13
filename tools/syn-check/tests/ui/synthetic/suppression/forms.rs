//! syn-check: allow-file(type-per-file) -- 内側の doc コメント
pub struct First;

pub struct Second; // syn-check: allow(type-per-file) -- 行末のコメント

/* syn-check: allow(type-per-file) -- ブロックコメント */
pub struct Third;

//syn-check:allow(type-per-file)--空白なし
pub struct Fourth;

    // SYN-CHECK: ALLOW(TYPE-PER-FILE) -- 大文字
pub struct Fifth;

/** syn-check: allow(type-per-file) -- 外側の doc のブロックコメント */
pub struct Sixth;

// 注記の中の syn-check: は指定の形ではない
pub const NOTE: &str = "syn-check: allow(type-per-file) -- 文字列の中";
