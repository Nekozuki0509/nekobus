use std::fmt;

/// `call` / `send` / `emit` の失敗。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// 相手がいない。実行されていない。
    Unreachable(String),
    /// 時間内に返事がなかった。実行されたかは分からない。
    Timeout(String),
    /// 相手のハンドラがエラーを返した。
    Remote(String),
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
            Self::Remote(s) => write!(f, "相手側のエラー: {s}"),
            Self::Transport(s) => write!(f, "通信の失敗: {s}"),
            Self::Codec(s) => write!(f, "変換の失敗: {s}"),
        }
    }
}

impl std::error::Error for CallError {}
