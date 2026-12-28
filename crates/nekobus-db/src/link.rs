//! 他のテーブルの行への参照。

use std::fmt;

use anyhow::{Context as _, Result, bail};
use surrealdb::types::{RecordId, Value};

use crate::{ColumnType, Key, Record, table::from_row};

/// 他のテーブルの行への参照。普段は主キーだけを持ち、`fetch` すると中身も入る。
pub struct Link<R: Record> {
    key: R::Key,
    value: Option<Box<R>>,
}

impl<R: Record> Link<R> {
    pub fn to(key: impl Into<R::Key>) -> Self {
        Self { key: key.into(), value: None }
    }

    pub fn key(&self) -> &R::Key {
        &self.key
    }

    /// `fetch` していなければ `None`。
    pub fn value(&self) -> Option<&R> {
        self.value.as_deref()
    }

    pub fn into_value(self) -> Option<R> {
        self.value.map(|v| *v)
    }
}

impl<R: Record<Key: Clone> + Clone> Clone for Link<R> {
    fn clone(&self) -> Self {
        Self { key: self.key.clone(), value: self.value.clone() }
    }
}
impl<R: Record<Key: fmt::Debug>> fmt::Debug for Link<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{:?}", R::TABLE, self.key)
    }
}
/// 同じ行を指していれば等しい。
impl<R: Record<Key: PartialEq>> PartialEq for Link<R> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl<R: Record<Key: Default>> Default for Link<R> {
    fn default() -> Self {
        Self { key: R::Key::default(), value: None }
    }
}

/// マクロが `#[from]` と `#[to]` のテーブル名を知るためのもの。
pub trait LinkType {
    const TABLE: &'static str;
}
impl<R: Record> LinkType for Link<R> {
    const TABLE: &'static str = R::TABLE;
}

/// [`Query::fetch`](crate::Query::fetch) で参照先を読める列の型。
pub trait Fetch {}
impl<R: Record> Fetch for Link<R> {}
impl<T: Fetch> Fetch for Option<T> {}
impl<T: Fetch> Fetch for Vec<T> {}

impl<R: Record> ColumnType for Link<R> {
    fn sql() -> String {
        format!("record<{}>", R::TABLE)
    }
    fn to_db(&self) -> Value {
        // 使えないキー(空など)は NONE にして、DB に断らせる
        self.key.to_key().map_or(Value::None, |key| Value::RecordId(RecordId::new(R::TABLE, key)))
    }
    fn from_db(value: Value) -> Result<Self> {
        match value {
            Value::RecordId(id) => Ok(Self { key: R::Key::from_key(id.key)?, value: None }),
            Value::Object(ref object) => {
                let Some(Value::RecordId(id)) = object.get("id") else { bail!("参照先に id がありません") };
                let key = R::Key::from_key(id.key.clone())?;
                Ok(Self { key, value: Some(Box::new(from_row(value).context("参照先を読めません")?)) })
            }
            other => bail!("参照ではありません: {other:?}"),
        }
    }
}
