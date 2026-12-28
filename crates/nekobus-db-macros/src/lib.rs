//! `#[record]` と `#[value]`。使い方は `nekobus-db` を参照。

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as Tokens};
use quote::quote;
use syn::{
    Attribute, Data, DeriveInput, Error, Expr, Field, Fields, Ident, ItemStruct, LitStr, Result, Token, Type,
    ext::IdentExt, parse::Parse, parse_macro_input, punctuated::Punctuated,
};

/// 構造体をテーブルの行にする。
#[proc_macro_attribute]
pub fn record(args: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(args as TableArgs);
    let item = parse_macro_input!(item as ItemStruct);
    expand_record(args, item).unwrap_or_else(|e| e.to_compile_error()).into()
}

/// 列の中に入れる構造体や、決まった値だけを取る enum を作る。
#[proc_macro_attribute]
pub fn value(args: TokenStream, item: TokenStream) -> TokenStream {
    if !args.is_empty() {
        return Error::new(Span::call_site(), "#[value] に引数はありません").to_compile_error().into();
    }
    let item = parse_macro_input!(item as DeriveInput);
    expand_value(item).unwrap_or_else(|e| e.to_compile_error()).into()
}

// ───────────── 引数 ─────────────

#[derive(Default)]
struct TableArgs {
    table: Option<String>,
    /// (UNIQUE か, 列)
    indexes: Vec<(bool, Vec<Ident>)>,
}

impl Parse for TableArgs {
    fn parse(input: syn::parse::ParseStream) -> Result<Self> {
        let mut args = Self::default();
        while !input.is_empty() {
            let name: Ident = input.parse()?;
            match name.to_string().as_str() {
                "table" => {
                    input.parse::<Token![=]>()?;
                    args.table = Some(input.parse::<LitStr>()?.value());
                }
                kind @ ("unique" | "index") => {
                    let inner;
                    syn::parenthesized!(inner in input);
                    let columns = Punctuated::<Ident, Token![,]>::parse_terminated(&inner)?;
                    args.indexes.push((kind == "unique", columns.into_iter().collect()));
                }
                _ => return Err(Error::new(name.span(), "使えるのは table = \"..\"、unique(..)、index(..)")),
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(args)
    }
}

struct Convert {
    using: LitStr,
    fallback: Expr,
}

impl Parse for Convert {
    fn parse(input: syn::parse::ParseStream) -> Result<Self> {
        let using = input.parse()?;
        input.parse::<Token![,]>()?;
        Ok(Self { using, fallback: input.parse()? })
    }
}

#[derive(PartialEq)]
enum Role {
    Column,
    Key { auto: bool },
    From,
    To,
}

struct Column {
    ident: Ident,
    ty: Type,
    name: String,
    role: Role,
    unique: bool,
    index: bool,
    default: Option<Expr>,
    convert: Option<Convert>,
}

fn take(attrs: &mut Vec<Attribute>, name: &str) -> Option<Attribute> {
    let at = attrs.iter().position(|a| a.path().is_ident(name))?;
    Some(attrs.remove(at))
}

fn column(field: &mut Field) -> Result<Column> {
    let ident = field.ident.clone().expect("名前付きの項目");
    let name = ident.unraw().to_string();
    let attrs = &mut field.attrs;
    let mut role = Role::Column;
    if let Some(attr) = take(attrs, "key") {
        let auto = match &attr.meta {
            syn::Meta::Path(_) => false,
            _ => {
                let word: Ident = attr.parse_args()?;
                if word != "auto" {
                    return Err(Error::new(word.span(), "使えるのは #[key] と #[key(auto)]"));
                }
                true
            }
        };
        role = Role::Key { auto };
    }
    if take(attrs, "from").is_some() {
        role = Role::From;
    }
    if take(attrs, "to").is_some() {
        role = Role::To;
    }
    let column = Column {
        ty: field.ty.clone(),
        role,
        unique: take(attrs, "unique").is_some(),
        index: take(attrs, "index").is_some(),
        default: take(attrs, "default").map(|a| a.parse_args()).transpose()?,
        convert: take(attrs, "convert").map(|a| a.parse_args()).transpose()?,
        name,
        ident,
    };
    let plain = column.role == Role::Column;
    if !plain && (column.unique || column.index || column.default.is_some() || column.convert.is_some()) {
        return Err(Error::new(
            column.ident.span(),
            "#[key]、#[from]、#[to] は、ほかの指定と一緒に使えません",
        ));
    }
    if plain && matches!(column.name.as_str(), "id" | "in" | "out") {
        return Err(Error::new(column.ident.span(), "id、in、out は SurrealDB が使う名前です"));
    }
    Ok(column)
}

fn snake(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_uppercase() && i > 0 {
            out.push('_');
        }
        out.extend(c.to_lowercase());
    }
    out
}

fn named(fields: &mut Fields, span: Span) -> Result<&mut Punctuated<Field, Token![,]>> {
    match fields {
        Fields::Named(f) => Ok(&mut f.named),
        _ => Err(Error::new(span, "名前付きの項目が必要です")),
    }
}

// ───────────── record ─────────────

fn expand_record(args: TableArgs, mut item: ItemStruct) -> Result<Tokens> {
    let db = quote!(::nekobus_db);
    let me = item.ident.clone();
    if !item.generics.params.is_empty() {
        return Err(Error::new(me.span(), "型引数は使えません"));
    }
    let table = args.table.unwrap_or_else(|| snake(&me.to_string()));
    if table.is_empty() || !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(Error::new(me.span(), "テーブル名は英数字と _"));
    }
    let mut columns = Vec::new();
    let mut vis = Vec::new();
    for field in named(&mut item.fields, me.span())? {
        vis.push(field.vis.clone());
        columns.push(column(field)?);
    }

    let keys: Vec<&Column> = columns.iter().filter(|c| matches!(c.role, Role::Key { .. })).collect();
    let auto = keys.iter().any(|c| c.role == Role::Key { auto: true });
    if keys.is_empty() {
        return Err(Error::new(me.span(), "#[key] を付けた項目が必要です"));
    }
    if auto && keys.len() > 1 {
        return Err(Error::new(keys[1].ident.span(), "#[key(auto)] は1つだけで使います"));
    }
    let relation = match (find(&columns, Role::From), find(&columns, Role::To)) {
        (None, None) => quote!(None),
        (Some(from), Some(to)) => {
            let (from, to) = (&from.ty, &to.ty);
            quote!(Some((<#from as #db::LinkType>::TABLE, <#to as #db::LinkType>::TABLE)))
        }
        _ => return Err(Error::new(me.span(), "#[from] と #[to] は両方必要です")),
    };

    let key_types: Vec<_> = keys.iter().map(|c| &c.ty).collect();
    let key_idents: Vec<_> = keys.iter().map(|c| &c.ident).collect();
    let (key_type, key_value, key_pattern) = if keys.len() == 1 {
        let (t, i) = (key_types[0], key_idents[0]);
        (quote!(#t), quote!(self.#i.clone()), quote!(#i))
    } else {
        (
            quote!((#(#key_types),*)),
            quote!((#(self.#key_idents.clone()),*)),
            quote!((#(#key_idents),*)),
        )
    };
    let key_body = if auto {
        let i = key_idents[0];
        quote!(if self.#i.is_empty() { return Ok(None); })
    } else {
        quote!()
    };

    // 列の定数
    let mut position = 0;
    let consts = columns.iter().zip(&vis).map(|(c, vis)| {
        let name = Ident::new(&c.name.to_uppercase(), c.ident.span());
        let ty = &c.ty;
        let sql = match c.role {
            Role::Key { .. } if keys.len() == 1 => "record::id(id)".to_string(),
            Role::Key { .. } => {
                position += 1;
                format!("record::id(id)[{}]", position - 1)
            }
            _ => format!("`{}`", stored(c)),
        };
        let plain = !matches!(c.role, Role::Key { .. });
        quote!(#vis const #name: #db::Column<#me, #ty> = #db::Column::new(#sql, #plain);)
    });
    let consts: Vec<_> = consts.collect();

    let data: Vec<&Column> = columns.iter().filter(|c| !matches!(c.role, Role::Key { .. })).collect();
    let data_idents: Vec<_> = data.iter().map(|c| &c.ident).collect();
    let data_names: Vec<_> = data.iter().map(|c| stored(c)).collect();

    let definitions = columns.iter().filter(|c| c.role == Role::Column).map(|c| {
        let (name, ty) = (&c.name, &c.ty);
        let default = option(c.default.as_ref().map(|e| literal(&db, ty, e)));
        let convert = option(c.convert.as_ref().map(|c| {
            let (using, fallback) = (&c.using, literal(&db, ty, &c.fallback));
            quote!((#using, #fallback))
        }));
        quote!(#db::schema::Field::new::<#ty>(#name, #default, #convert))
    });
    let mut indexes: Vec<(bool, Vec<String>)> = Vec::new();
    for c in &columns {
        if c.unique {
            indexes.push((true, vec![c.name.clone()]));
        } else if c.index {
            indexes.push((false, vec![c.name.clone()]));
        }
    }
    for (unique, names) in args.indexes {
        let mut stored_names = Vec::new();
        for name in names {
            let found = data.iter().find(|c| c.ident == name);
            let found = found.ok_or_else(|| Error::new(name.span(), "索引にできる列がありません"))?;
            stored_names.push(stored(found));
        }
        indexes.push((unique, stored_names));
    }
    let indexes =
        indexes.iter().map(|(unique, names)| quote!(#db::schema::Index::new(#unique, &[#(#names),*])));

    Ok(quote! {
        #item

        #[allow(dead_code)]
        impl #me {
            #(#consts)*
        }

        impl #db::Record for #me {
            type Key = #key_type;
            const TABLE: &'static str = #table;
            const RELATION: Option<(&'static str, &'static str)> = #relation;

            fn schema() -> #db::schema::TableSchema {
                #db::schema::TableSchema {
                    name: Self::TABLE,
                    relation: Self::RELATION,
                    fields: vec![#(#definitions),*],
                    indexes: vec![#(#indexes),*],
                }
            }
            fn key(&self) -> #db::__private::Result<Option<#db::__private::RecordIdKey>> {
                #key_body
                #db::Key::to_key(&#key_value).map(Some)
            }
            fn set_key(&mut self, key: #db::__private::RecordIdKey) -> #db::__private::Result<()> {
                let #key_pattern = <Self::Key as #db::Key>::from_key(key)?;
                #(self.#key_idents = #key_idents;)*
                Ok(())
            }
            fn columns(&self) -> Vec<(&'static str, #db::__private::Value)> {
                vec![#((#data_names, #db::ColumnType::to_db(&self.#data_idents))),*]
            }
            fn from_columns(
                key: #db::__private::RecordIdKey,
                mut columns: #db::__private::Object,
            ) -> #db::__private::Result<Self> {
                let #key_pattern = <Self::Key as #db::Key>::from_key(key)?;
                #(let #data_idents = #db::__private::field(&mut columns, #data_names)?;)*
                Ok(Self { #(#key_idents,)* #(#data_idents,)* })
            }
        }
    })
}

fn find(columns: &[Column], role: Role) -> Option<&Column> {
    columns.iter().find(|c| c.role == role)
}

/// DB での列名。
fn stored(c: &Column) -> String {
    match c.role {
        Role::From => "in".into(),
        Role::To => "out".into(),
        _ => c.name.clone(),
    }
}

fn option(tokens: Option<Tokens>) -> Tokens {
    match tokens {
        Some(t) => quote!(Some(#t)),
        None => quote!(None),
    }
}

/// Rust の式を、その列の型の値として SQL に直す。
fn literal(db: &Tokens, ty: &Type, expr: &Expr) -> Tokens {
    quote!({
        let value: #ty = #expr;
        #db::__private::to_sql(&#db::ColumnType::to_db(&value))
    })
}

// ───────────── value ─────────────

fn expand_value(mut item: DeriveInput) -> Result<Tokens> {
    let db = quote!(::nekobus_db);
    let me = item.ident.clone();
    if !item.generics.params.is_empty() {
        return Err(Error::new(me.span(), "型引数は使えません"));
    }
    let body = match &mut item.data {
        Data::Struct(data) => {
            let fields = named(&mut data.fields, me.span())?;
            let idents: Vec<_> = fields.iter().map(|f| f.ident.clone().unwrap()).collect();
            let names: Vec<_> = idents.iter().map(|i| i.unraw().to_string()).collect();
            let types: Vec<_> = fields.iter().map(|f| f.ty.clone()).collect();
            quote! {
                fn sql() -> String {
                    #db::__private::object_sql(&[#((#names, <#types as #db::ColumnType>::sql(), <#types as #db::ColumnType>::flexible().is_some())),*])
                }
                fn flexible() -> Option<String> {
                    let loose = [#(<#types as #db::ColumnType>::flexible().is_some()),*];
                    loose.contains(&true).then(String::new)
                }
                fn to_db(&self) -> #db::__private::Value {
                    let mut object = #db::__private::Object::new();
                    #(#db::__private::insert(&mut object, #names, #db::ColumnType::to_db(&self.#idents));)*
                    #db::__private::Value::Object(object)
                }
                fn from_db(value: #db::__private::Value) -> #db::__private::Result<Self> {
                    let mut object = #db::__private::object(value)?;
                    #(let #idents = #db::__private::field(&mut object, #names)?;)*
                    Ok(Self { #(#idents),* })
                }
            }
        }
        Data::Enum(data) => {
            let mut idents = Vec::new();
            let mut names = Vec::new();
            for variant in &mut data.variants {
                if !matches!(variant.fields, Fields::Unit) {
                    return Err(Error::new(variant.ident.span(), "中身のない variant だけ使えます"));
                }
                let name = take(&mut variant.attrs, "rename").map(|a| a.parse_args::<LitStr>()).transpose()?;
                names.push(name.map_or_else(|| snake(&variant.ident.unraw().to_string()), |n| n.value()));
                idents.push(variant.ident.clone());
            }
            let expected = names.join("、");
            quote! {
                fn sql() -> String {
                    #db::__private::enum_sql(&[#(#names),*])
                }
                fn to_db(&self) -> #db::__private::Value {
                    #db::__private::Value::String(match self { #(Self::#idents => #names),* }.to_string())
                }
                fn from_db(value: #db::__private::Value) -> #db::__private::Result<Self> {
                    let text = <String as #db::ColumnType>::from_db(value)?;
                    match text.as_str() {
                        #(#names => Ok(Self::#idents),)*
                        _ => Err(#db::__private::unknown(&text, #expected)),
                    }
                }
            }
        }
        Data::Union(_) => return Err(Error::new(me.span(), "union は使えません")),
    };
    Ok(quote! {
        #item
        impl #db::ColumnType for #me {
            #body
        }
    })
}
