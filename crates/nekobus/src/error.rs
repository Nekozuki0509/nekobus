use std::fmt;

/// `call` / `send` / `emit` の失敗。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// 相手がいない。実行されていない。
    Unreachable(String),
    /// 時間内に返事がなかった。実行されたかは分からない。
    Timeout(String),
    /// 相手のサービスの中で問題が起きた(ハンドラが `Err` を返した)。相手側でも管理者に知らせる。
    ///
    /// 文章は人が読むためのもの。処理を分けたい理由は、返事の型(`Result<_, 自分の enum>` など)に入れる。
    Internal(String),
    /// 通信そのものの失敗。
    Transport(String),
    /// 型の変換に失敗した。
    Codec(String),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable(s) => write!(f, "相手がいません: {s}"),
            Self::Timeout(s) => write!(f, "時間内に返事がありません: {s}"),
            Self::Internal(s) => write!(f, "相手の内部エラー: {s}"),
            Self::Transport(s) => write!(f, "通信の失敗: {s}"),
            Self::Codec(s) => write!(f, "変換の失敗: {s}"),
        }
    }
}

impl std::error::Error for CallError {}
