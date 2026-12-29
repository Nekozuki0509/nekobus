//! 断ることのある処理の結果。

use std::fmt;

/// うまくいかなかった理由。
#[derive(Debug)]
pub enum Fail<R> {
    /// 頼んだ側が原因で断った。型付きで届く。
    Refused(R),
    /// 処理した側の問題。頼んだ側には `CallError::Internal` として届く。
    Internal(anyhow::Error),
}

/// 断ることのある処理の結果。`?` は、断る理由([`macro@crate::Refusal`] を付けた型)と `anyhow::Error` の両方に使える。
///
/// ```
/// use nekobus::{Answer, Refusal};
///
/// #[derive(Debug, PartialEq, Refusal)]
/// enum Refusal { NotFound, NotEnough { have: u64 } }
///
/// fn find(id: u64) -> anyhow::Result<Option<u64>> { Ok((id == 1).then_some(10)) }
///
/// fn withdraw(id: u64, amount: u64) -> Answer<u64, Refusal> {
///     let have = find(id)?.ok_or(Refusal::NotFound)?;
///     if have < amount {
///         return Err(Refusal::NotEnough { have }.into());
///     }
///     Ok(have - amount)
/// }
/// # use nekobus::Fail;
/// assert!(matches!(withdraw(1, 3), Ok(7)));
/// assert!(matches!(withdraw(1, 99), Err(Fail::Refused(Refusal::NotEnough { have: 10 }))));
/// ```
pub type Answer<T, R> = Result<T, Fail<R>>;

impl<R> From<anyhow::Error> for Fail<R> {
    fn from(error: anyhow::Error) -> Self {
        Self::Internal(error)
    }
}
impl<R: fmt::Debug> fmt::Display for Fail<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(reason) => write!(f, "断られました: {reason:?}"),
            Self::Internal(error) => write!(f, "{error}"),
        }
    }
}
/// 理由を分けないときに、`?` で `anyhow::Error` にまとめられるようにする。
impl<R: fmt::Debug> std::error::Error for Fail<R> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(_) => None,
            Self::Internal(error) => error.source(),
        }
    }
}

/// トランザクションの失敗を表せる型: [`macro@crate::TxError`] を付けた enum、[`Fail`]、`anyhow::Error`。
pub trait TxError: From<anyhow::Error> + Send {
    /// 内部の問題なら、その中身。
    fn internal(&self) -> Option<&anyhow::Error>;
}
impl TxError for anyhow::Error {
    fn internal(&self) -> Option<&anyhow::Error> {
        Some(self)
    }
}
impl<R: Send> TxError for Fail<R> {
    fn internal(&self) -> Option<&anyhow::Error> {
        match self {
            Self::Refused(_) => None,
            Self::Internal(error) => Some(error),
        }
    }
}
