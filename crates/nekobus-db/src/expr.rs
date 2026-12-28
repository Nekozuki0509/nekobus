//! 条件や計算の式。値は埋め込まず、必ず変数として渡す。

use std::{
    marker::PhantomData,
    ops::{Add, Div, Mul, Not, Sub},
};

use surrealdb::types::{Value, Variables};

use crate::{ColumnType, Numeric};

#[derive(Clone, Debug)]
pub enum Part {
    Sql(String),
    Bind(Value),
}

/// SQL の断片。描画するときに変数名を決める。
#[derive(Clone, Debug, Default)]
pub struct Sql(pub Vec<Part>);

impl Sql {
    pub fn text(text: impl Into<String>) -> Self {
        Self(vec![Part::Sql(text.into())])
    }
    pub fn push(&mut self, text: impl Into<String>) -> &mut Self {
        self.0.push(Part::Sql(text.into()));
        self
    }
    pub fn bind(&mut self, value: Value) -> &mut Self {
        self.0.push(Part::Bind(value));
        self
    }
    pub fn append(&mut self, other: Sql) -> &mut Self {
        self.0.extend(other.0);
        self
    }
    pub fn render(self) -> (String, Variables) {
        let (mut sql, mut vars, mut count) = (String::new(), Variables::new(), 0);
        for part in self.0 {
            match part {
                Part::Sql(text) => sql.push_str(&text),
                Part::Bind(value) => {
                    let name = format!("b{count}");
                    count += 1;
                    sql.push('$');
                    sql.push_str(&name);
                    vars.insert(name, value);
                }
            }
        }
        (sql, vars)
    }
}

/// 型 `T` の値になる式。条件は `Expr<bool>`。
#[derive(Clone, Debug)]
#[must_use = "filter や select に渡して使います"]
pub struct Expr<T> {
    pub(crate) sql: Sql,
    _t: PhantomData<fn() -> T>,
}

impl<T> Expr<T> {
    pub(crate) fn new(sql: Sql) -> Self {
        Self { sql, _t: PhantomData }
    }
}

/// `R` の列。`#[record]` が `Account::BALANCE` のような定数として作る。
pub struct Column<R, T> {
    pub(crate) sql: &'static str,
    /// テーブルにそのまま入っている列(主キーは違う)
    pub(crate) stored: bool,
    _t: PhantomData<fn() -> (R, T)>,
}

impl<R, T> Column<R, T> {
    #[doc(hidden)]
    pub const fn new(sql: &'static str, stored: bool) -> Self {
        Self { sql, stored, _t: PhantomData }
    }
}
impl<R, T> Clone for Column<R, T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<R, T> Copy for Column<R, T> {}

/// 式として使えるもの: 値、列、式。
pub trait IntoExpr<T> {
    fn into_expr(self) -> Expr<T>;
}

impl<T: ColumnType> IntoExpr<T> for T {
    fn into_expr(self) -> Expr<T> {
        Expr::new(Sql(vec![Part::Bind(self.to_db())]))
    }
}
/// `Option` の列と、中身の値をそのまま比べられる。
impl<T: ColumnType> IntoExpr<Option<T>> for T {
    fn into_expr(self) -> Expr<Option<T>> {
        Expr::new(Sql(vec![Part::Bind(self.to_db())]))
    }
}
impl IntoExpr<String> for &str {
    fn into_expr(self) -> Expr<String> {
        IntoExpr::<String>::into_expr(self.to_string())
    }
}
impl IntoExpr<Option<String>> for &str {
    fn into_expr(self) -> Expr<Option<String>> {
        IntoExpr::<Option<String>>::into_expr(self.to_string())
    }
}
impl<T> IntoExpr<T> for Expr<T> {
    fn into_expr(self) -> Expr<T> {
        self
    }
}
impl<R, T> IntoExpr<T> for Column<R, T> {
    fn into_expr(self) -> Expr<T> {
        Expr::new(Sql::text(self.sql))
    }
}

fn binary<T>(a: Sql, op: &str, b: Sql) -> Expr<T> {
    let mut sql = Sql::text("(");
    sql.append(a).push(format!(" {op} ")).append(b).push(")");
    Expr::new(sql)
}

fn call<T>(function: &str, args: impl IntoIterator<Item = Sql>) -> Expr<T> {
    let mut sql = Sql::text(format!("{function}("));
    for (i, arg) in args.into_iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        sql.append(arg);
    }
    sql.push(")");
    Expr::new(sql)
}

/// 列と式で同じメソッドを使えるようにする。
macro_rules! both {
    ([$($generic:tt)*] $ty:ty { $($body:tt)* }) => {
        impl<R, $($generic)*> Column<R, $ty> { $($body)* }
        impl<$($generic)*> Expr<$ty> { $($body)* }
    };
}

macro_rules! compare {
    ($($method:ident $op:literal),+) => {$(
        pub fn $method(self, other: impl IntoExpr<T>) -> Expr<bool> {
            binary(IntoExpr::<T>::into_expr(self).sql, $op, other.into_expr().sql)
        }
    )+};
}

both!([T] T {
    compare!(eq "=", ne "!=", gt ">", ge ">=", lt "<", le "<=");

    /// どれかに一致する。
    pub fn one_of<V: IntoExpr<T>>(self, values: impl IntoIterator<Item = V>) -> Expr<bool> {
        let mut list = Sql::text("[");
        for (i, value) in values.into_iter().enumerate() {
            if i > 0 {
                list.push(", ");
            }
            list.append(value.into_expr().sql);
        }
        list.push("]");
        binary(IntoExpr::<T>::into_expr(self).sql, "IN", list)
    }
});

both!([T] Option<T> {
    pub fn is_none(self) -> Expr<bool> {
        binary(IntoExpr::<Option<T>>::into_expr(self).sql, "=", Sql::text("NONE"))
    }
    pub fn is_some(self) -> Expr<bool> {
        binary(IntoExpr::<Option<T>>::into_expr(self).sql, "!=", Sql::text("NONE"))
    }
});

both!([T: ColumnType] Vec<T> {
    /// 配列に含む。
    pub fn has(self, value: impl IntoExpr<T>) -> Expr<bool> {
        binary(IntoExpr::<Vec<T>>::into_expr(self).sql, "CONTAINS", value.into_expr().sql)
    }
    /// 要素の数。
    pub fn len(self) -> Expr<u64> {
        call("array::len", [IntoExpr::<Vec<T>>::into_expr(self).sql])
    }
});

both!([] String {
    /// 文字列の一部に含む。
    pub fn contains(self, text: impl IntoExpr<String>) -> Expr<bool> {
        call("string::contains", [IntoExpr::<String>::into_expr(self).sql, text.into_expr().sql])
    }
    pub fn starts_with(self, text: impl IntoExpr<String>) -> Expr<bool> {
        call("string::starts_with", [IntoExpr::<String>::into_expr(self).sql, text.into_expr().sql])
    }
    pub fn ends_with(self, text: impl IntoExpr<String>) -> Expr<bool> {
        call("string::ends_with", [IntoExpr::<String>::into_expr(self).sql, text.into_expr().sql])
    }
    pub fn lowercase(self) -> Expr<String> {
        call("string::lowercase", [IntoExpr::<String>::into_expr(self).sql])
    }
});

both!([T: Numeric] T {
    pub fn sum(self) -> Expr<T> {
        call("math::sum", [IntoExpr::<T>::into_expr(self).sql])
    }
    pub fn avg(self) -> Expr<f64> {
        call("math::mean", [IntoExpr::<T>::into_expr(self).sql])
    }
    pub fn min(self) -> Expr<T> {
        call("math::min", [IntoExpr::<T>::into_expr(self).sql])
    }
    pub fn max(self) -> Expr<T> {
        call("math::max", [IntoExpr::<T>::into_expr(self).sql])
    }
});

/// 件数。`group_by(..).select(count())` のように使う。
pub fn count() -> Expr<u64> {
    call("count", [])
}

macro_rules! operators {
    ($($trait:ident $method:ident $op:literal),+) => {$(
        impl<R, T: Numeric, V: IntoExpr<T>> $trait<V> for Column<R, T> {
            type Output = Expr<T>;
            fn $method(self, other: V) -> Expr<T> {
                binary(IntoExpr::<T>::into_expr(self).sql, $op, other.into_expr().sql)
            }
        }
        impl<T: Numeric, V: IntoExpr<T>> $trait<V> for Expr<T> {
            type Output = Expr<T>;
            fn $method(self, other: V) -> Expr<T> {
                binary(self.sql, $op, other.into_expr().sql)
            }
        }
    )+};
}
operators!(Add add "+", Sub sub "-", Mul mul "*", Div div "/");

impl Expr<bool> {
    pub fn and(self, other: impl IntoExpr<bool>) -> Self {
        binary(self.sql, "AND", other.into_expr().sql)
    }
    pub fn or(self, other: impl IntoExpr<bool>) -> Self {
        binary(self.sql, "OR", other.into_expr().sql)
    }
}
impl Not for Expr<bool> {
    type Output = Self;
    fn not(self) -> Self {
        call("!", [self.sql])
    }
}

/// SurrealQL をそのまま式として使う。値は `$名前` と書いて [`Expr::bind`] で渡す。
///
/// ```
/// # use nekobus_db::{Expr, raw};
/// let long: Expr<bool> = raw("string::len(name) > $n").bind("n", 5);
/// ```
pub fn raw<T>(sql: &str) -> Expr<T> {
    Expr::new(Sql(vec![Part::Sql("(".into()), Part::Sql(sql.into()), Part::Sql(")".into())]))
}

impl<T> Expr<T> {
    /// [`raw`] の中の `$name` に値を入れる。
    pub fn bind(self, name: &str, value: impl ColumnType) -> Self {
        let (marker, value) = (format!("${name}"), value.to_db());
        let mut parts = Vec::new();
        for part in self.sql.0 {
            let Part::Sql(text) = part else {
                parts.push(part);
                continue;
            };
            let (mut rest, mut done) = (text.as_str(), String::new());
            while let Some(at) = rest.find(&marker) {
                let after = &rest[at + marker.len()..];
                done.push_str(&rest[..at]);
                if after.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
                    done.push_str(&marker); // `$n` を探しているときの `$name`
                } else {
                    parts.push(Part::Sql(std::mem::take(&mut done)));
                    parts.push(Part::Bind(value.clone()));
                }
                rest = after;
            }
            done.push_str(rest);
            parts.push(Part::Sql(done));
        }
        Self::new(Sql(parts))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rendering() {
        const A: Column<(), u64> = Column::new("`a`", true);
        const S: Column<(), Option<String>> = Column::new("`s`", true);
        let (sql, vars) = A.gt(1).and(S.eq("x")).or(!(A + 2).eq(A)).sql.render();
        assert_eq!(sql, "(((`a` > $b0) AND (`s` = $b1)) OR !(((`a` + $b2) = `a`)))");
        assert_eq!(vars.len(), 3);
        let (sql, vars) = raw::<bool>("x > $n AND y = $name AND z < $n").bind("n", 1).bind("name", 2).sql.render();
        assert_eq!(sql, "(x > $b0 AND y = $b1 AND z < $b2)");
        assert_eq!(vars.len(), 3);
    }
}
