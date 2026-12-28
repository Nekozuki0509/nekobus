//! 列と主キーに使える型。

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use anyhow::{Context as _, Result, anyhow, bail};
use surrealdb::types::{Array, Bytes, Datetime, Decimal, Number, Object, RecordIdKey, SurrealValue, ToSql, Uuid, Value};

/// 列に入れられる型。自分の型は [`macro@crate::value`] で作る。
pub trait ColumnType: Sized + Send + Sync + 'static {
    /// SurrealQL での型。
    fn sql() -> String;
    /// `$value` が満たすべき条件。
    fn assert() -> Option<String> {
        None
    }
    /// キーの決まっていない辞書が入る場所(列からの相対。`""` か `.*`)。
    fn flexible() -> Option<String> {
        None
    }
    fn to_db(&self) -> Value;
    fn from_db(value: Value) -> Result<Self>;
}

/// 合計や平均を取れる型。
pub trait Numeric: ColumnType + Default {}

macro_rules! simple {
    ($($ty:ty => $sql:literal),+ $(,)?) => {$(
        impl ColumnType for $ty {
            fn sql() -> String {
                $sql.into()
            }
            fn to_db(&self) -> Value {
                self.clone().into_value()
            }
            fn from_db(value: Value) -> Result<Self> {
                <$ty>::from_value(value).map_err(|e| anyhow!("{e}"))
            }
        }
    )+};
}
simple!(
    String => "string",
    bool => "bool",
    Datetime => "datetime",
    Duration => "duration",
    Bytes => "bytes",
    Uuid => "uuid",
    Decimal => "decimal",
    Value => "any",
);
impl Numeric for Decimal {}

macro_rules! integers {
    ($($ty:ty),+) => {$(
        impl ColumnType for $ty {
            fn sql() -> String {
                "int".into()
            }
            fn assert() -> Option<String> {
                let low = (i128::from(<$ty>::MIN) > i128::from(i64::MIN)).then(|| format!("$value >= {}", <$ty>::MIN));
                let high = (i128::from(<$ty>::MAX) < i128::from(i64::MAX)).then(|| format!("$value <= {}", <$ty>::MAX));
                let all: Vec<_> = low.into_iter().chain(high).collect();
                (!all.is_empty()).then(|| all.join(" AND "))
            }
            fn to_db(&self) -> Value {
                // `int` は i64。入らない値は、そのまま渡して DB に断らせる
                match i64::try_from(*self) {
                    Ok(n) => Value::Number(Number::Int(n)),
                    Err(_) => self.into_value(),
                }
            }
            fn from_db(value: Value) -> Result<Self> {
                <$ty>::from_value(value).map_err(|e| anyhow!("{e}"))
            }
        }
        impl Numeric for $ty {}
    )+};
}
integers!(i8, i16, i32, i64, u8, u16, u32, u64);

macro_rules! floats {
    ($($ty:ty),+) => {$(
        impl ColumnType for $ty {
            fn sql() -> String {
                "float".into()
            }
            fn to_db(&self) -> Value {
                Value::Number(Number::Float(f64::from(*self)))
            }
            fn from_db(value: Value) -> Result<Self> {
                match value {
                    Value::Number(Number::Int(n)) => Ok(n as $ty),
                    other => f64::from_value(other).map(|n| n as $ty).map_err(|e| anyhow!("{e}")),
                }
            }
        }
        impl Numeric for $ty {}
    )+};
}
floats!(f32, f64);

impl<T: ColumnType> ColumnType for Option<T> {
    fn sql() -> String {
        format!("option<{}>", T::sql())
    }
    fn assert() -> Option<String> {
        T::assert().map(|a| format!("$value = NONE OR ({a})"))
    }
    fn flexible() -> Option<String> {
        T::flexible()
    }
    fn to_db(&self) -> Value {
        self.as_ref().map_or(Value::None, T::to_db)
    }
    fn from_db(value: Value) -> Result<Self> {
        match value {
            Value::None | Value::Null => Ok(None),
            other => T::from_db(other).map(Some),
        }
    }
}

impl<T: ColumnType> ColumnType for Vec<T> {
    fn sql() -> String {
        format!("array<{}>", T::sql())
    }
    fn flexible() -> Option<String> {
        T::flexible().map(|inner| format!(".*{inner}"))
    }
    fn to_db(&self) -> Value {
        Value::Array(Array::from(self.iter().map(T::to_db).collect::<Vec<_>>()))
    }
    fn from_db(value: Value) -> Result<Self> {
        match value {
            Value::Array(items) => items.into_vec().into_iter().map(T::from_db).collect(),
            other => bail!("配列ではありません: {}", to_sql(&other)),
        }
    }
}

macro_rules! maps {
    ($($map:ident),+) => {$(
        /// キーの決まっていない辞書。
        impl<T: ColumnType> ColumnType for $map<String, T> {
            fn sql() -> String {
                "object".into()
            }
            fn flexible() -> Option<String> {
                Some(String::new())
            }
            fn to_db(&self) -> Value {
                let mut object = Object::new();
                for (key, value) in self {
                    object.insert(key.clone(), value.to_db());
                }
                Value::Object(object)
            }
            fn from_db(value: Value) -> Result<Self> {
                object(value)?.into_inner().into_iter().map(|(k, v)| Ok((k, T::from_db(v)?))).collect()
            }
        }
    )+};
}
maps!(BTreeMap, HashMap);

// ───────────── 主キー ─────────────

/// 主キーに使える型。複数の列を組み合わせるときはタプルになる。
pub trait Key: Sized + Send + Sync + 'static {
    fn to_key(&self) -> Result<RecordIdKey>;
    fn from_key(key: RecordIdKey) -> Result<Self>;
}

impl Key for String {
    fn to_key(&self) -> Result<RecordIdKey> {
        anyhow::ensure!(!self.is_empty(), "主キーが空です");
        Ok(RecordIdKey::String(self.clone()))
    }
    fn from_key(key: RecordIdKey) -> Result<Self> {
        match key {
            RecordIdKey::String(s) => Ok(s),
            other => bail!("主キーが文字列ではありません: {other:?}"),
        }
    }
}

impl Key for Uuid {
    fn to_key(&self) -> Result<RecordIdKey> {
        Ok(RecordIdKey::Uuid(*self))
    }
    fn from_key(key: RecordIdKey) -> Result<Self> {
        match key {
            RecordIdKey::Uuid(u) => Ok(u),
            other => bail!("主キーが UUID ではありません: {other:?}"),
        }
    }
}

macro_rules! integer_keys {
    ($($ty:ty),+) => {$(
        impl Key for $ty {
            fn to_key(&self) -> Result<RecordIdKey> {
                let n = i64::try_from(*self).with_context(|| format!("主キーが大きすぎます: {self}"))?;
                Ok(RecordIdKey::Number(n))
            }
            fn from_key(key: RecordIdKey) -> Result<Self> {
                match key {
                    RecordIdKey::Number(n) => {
                        <$ty>::try_from(n).with_context(|| format!("主キーの範囲外です: {n}"))
                    }
                    other => bail!("主キーが整数ではありません: {other:?}"),
                }
            }
        }
    )+};
}
integer_keys!(i32, i64, u32, u64);

macro_rules! tuple_keys {
    ($(($($name:ident . $index:tt),+)),+) => {$(
        impl<$($name: ColumnType),+> Key for ($($name,)+) {
            fn to_key(&self) -> Result<RecordIdKey> {
                Ok(RecordIdKey::Array(Array::from(vec![$(self.$index.to_db()),+])))
            }
            fn from_key(key: RecordIdKey) -> Result<Self> {
                let RecordIdKey::Array(items) = key else { bail!("主キーが配列ではありません: {key:?}") };
                let mut items = items.into_vec().into_iter();
                Ok(($($name::from_db(items.next().context("主キーの列が足りません")?)?,)+))
            }
        }
    )+};
}
tuple_keys!((A.0, B.1), (A.0, B.1, C.2), (A.0, B.1, C.2, D.3));

// ───────────── マクロ用 ─────────────

pub fn to_sql(value: &Value) -> String {
    value.to_sql()
}

pub fn object(value: Value) -> Result<Object> {
    match value {
        Value::Object(object) => Ok(object),
        other => bail!("オブジェクトではありません: {}", to_sql(&other)),
    }
}

/// 空の項目は、DB と同じく持たない形にする。
pub fn insert(object: &mut Object, name: &str, value: Value) {
    if !matches!(value, Value::None) {
        object.insert(name, value);
    }
}

/// 項目を取り出す。ないものは `NONE` として読む(`Option` 以外ならエラーになる)。
pub fn field<T: ColumnType>(object: &mut Object, name: &str) -> Result<T> {
    let value = object.remove(name).unwrap_or(Value::None);
    T::from_db(value).with_context(|| format!("{name} を読めません"))
}

pub fn object_sql(fields: &[(&str, String, bool)]) -> String {
    if fields.iter().any(|(_, _, flexible)| *flexible) {
        return "object".into();
    }
    let fields: Vec<_> = fields.iter().map(|(name, sql, _)| format!("`{name}`: {sql}")).collect();
    format!("{{ {} }}", fields.join(", "))
}

pub fn enum_sql(names: &[&str]) -> String {
    names.iter().map(|n| to_sql(&Value::String((*n).into()))).collect::<Vec<_>>().join(" | ")
}

pub fn unknown(found: &str, expected: &str) -> anyhow::Error {
    anyhow!("知らない値です: {found}(使えるのは {expected})")
}
