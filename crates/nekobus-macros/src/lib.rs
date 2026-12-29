//! `#[derive(Share)]` と `#[derive(Shared)]`。使い方は `nekobus` を参照。
//!
//! derive からは、相手の型の項目が見えない。そこで `Shared` が、項目の一覧を渡すマクロを型と同じ名前で作る
//! (型とマクロは名前空間が別なので、`use` すると両方が付いてくる)。
//! `Share` はそのマクロを呼び、一覧を付けて `__share` に渡してもらう。

mod fail;
mod typed;

use std::{
    collections::HashSet,
    hash::{DefaultHasher, Hash, Hasher},
};

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as Tokens};
use quote::{quote, quote_spanned};
use syn::{
    Attribute, Data, DeriveInput, Error, ExprClosure, Fields, Ident, Path, Result, Token,
    ext::IdentExt,
    parse::{Parse, ParseStream},
    parse_macro_input,
};

/// 断る理由の型に付ける。
#[proc_macro_derive(Refusal)]
pub fn refusal(item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as DeriveInput);
    fail::refusal(item).unwrap_or_else(|e| e.to_compile_error()).into()
}

/// トランザクションで起こり得る失敗を並べた enum に付ける。
#[proc_macro_derive(TxError)]
pub fn tx_error(item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as DeriveInput);
    fail::tx_error(item).unwrap_or_else(|e| e.to_compile_error()).into()
}

/// `nekobus::Rpc` を実装する。
#[proc_macro_derive(Rpc, attributes(rpc))]
pub fn rpc(item: TokenStream) -> TokenStream {
    typed(typed::Kind::Rpc, parse_macro_input!(item as DeriveInput))
}

/// `nekobus::Job` を実装する。
#[proc_macro_derive(Job, attributes(job))]
pub fn job(item: TokenStream) -> TokenStream {
    typed(typed::Kind::Job, parse_macro_input!(item as DeriveInput))
}

/// `nekobus::Event` を実装する。
#[proc_macro_derive(Event, attributes(event))]
pub fn event(item: TokenStream) -> TokenStream {
    typed(typed::Kind::Event, parse_macro_input!(item as DeriveInput))
}

fn typed(kind: typed::Kind, item: DeriveInput) -> TokenStream {
    typed::expand(kind, item).unwrap_or_else(|e| e.to_compile_error()).into()
}

/// 他のモジュールに見せる型。[`macro@Share`] の変換先にできる。
#[proc_macro_derive(Shared)]
pub fn shared(item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as DeriveInput);
    expand_shared(item).unwrap_or_else(|e| e.to_compile_error()).into()
}

/// 自分の型から、他のモジュールに見せる型への `From` を作る。
#[proc_macro_derive(Share, attributes(share))]
pub fn share(item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as DeriveInput);
    target(&item)
        .map(|Target { path, .. }| quote!(#path! { ::nekobus::__share, #item }))
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// `[相手の項目..] 自分の型の定義`
#[doc(hidden)]
#[proc_macro]
pub fn __share(input: TokenStream) -> TokenStream {
    let Listed { names, item } = parse_macro_input!(input as Listed);
    expand(names, item).unwrap_or_else(|e| e.to_compile_error()).into()
}

struct Listed {
    names: Vec<Ident>,
    item: DeriveInput,
}

impl Parse for Listed {
    fn parse(input: ParseStream) -> Result<Self> {
        let list;
        syn::bracketed!(list in input);
        let mut names = Vec::new();
        while !list.is_empty() {
            names.push(list.call(Ident::parse_any)?);
        }
        Ok(Self { names, item: input.parse()? })
    }
}

fn expand_shared(item: DeriveInput) -> Result<Tokens> {
    let me = &item.ident;
    if !item.generics.params.is_empty() {
        return Err(Error::new(me.span(), "型引数は使えません"));
    }
    let names: Vec<_> = match &item.data {
        Data::Struct(syn::DataStruct { fields: Fields::Named(fields), .. }) => {
            fields.named.iter().filter_map(|f| f.ident.clone()).collect()
        }
        Data::Enum(data) if data.variants.iter().all(|v| matches!(v.fields, Fields::Unit)) => {
            data.variants.iter().map(|v| v.ident.clone()).collect()
        }
        _ => {
            return Err(Error::new(me.span(), "名前付きの項目を持つ構造体か、中身のない enum だけ使えます"));
        }
    };
    // `macro_export` の名前はクレート全体で重なってはいけないので、定義の場所を混ぜる
    let span = me.span().unwrap();
    let mut hasher = DefaultHasher::new();
    (span.file(), span.line(), span.column()).hash(&mut hasher);
    let hidden = Ident::new(&format!("__shared_{}_{:x}", me.unraw(), hasher.finish()), Span::call_site());
    Ok(quote! {
        #[doc(hidden)]
        #[macro_export]
        #[allow(non_local_definitions)]
        macro_rules! #hidden {
            ($next:path, $($item:tt)*) => { $next! { [#(#names)*] $($item)* } };
        }
        #[doc(hidden)]
        #[allow(unused_imports)]
        pub use #hidden as #me;
    })
}

/// `#[share(Balance, can_borrow = |a| a.can_borrow())]`
struct Target {
    path: Path,
    computed: Vec<(Ident, ExprClosure)>,
}

impl Parse for Target {
    fn parse(input: ParseStream) -> Result<Self> {
        let path = input.parse()?;
        let mut computed = Vec::new();
        while !input.is_empty() {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                break;
            }
            let name = input.call(Ident::parse_any)?;
            input.parse::<Token![=]>()?;
            let closure: ExprClosure = input.parse()?;
            if closure.inputs.len() != 1 {
                return Err(Error::new_spanned(closure, "引数は1つです(例: |a| a.can_borrow())"));
            }
            computed.push((name, closure));
        }
        Ok(Self { path, computed })
    }
}

/// 項目や variant に付けたもの。
enum Mark {
    /// 何も書いていない
    Same,
    Named(Ident),
    Skip,
}

fn mark(attrs: &[Attribute]) -> Result<Mark> {
    let mut attrs = attrs.iter().filter(|a| a.path().is_ident("share"));
    let Some(attr) = attrs.next() else { return Ok(Mark::Same) };
    if let Some(extra) = attrs.next() {
        return Err(Error::new_spanned(extra, "#[share(..)] は1つだけです"));
    }
    let name = attr.parse_args_with(Ident::parse_any)?;
    Ok(if name == "skip" { Mark::Skip } else { Mark::Named(name) })
}

fn target(item: &DeriveInput) -> Result<Target> {
    let me = &item.ident;
    if !item.generics.params.is_empty() {
        return Err(Error::new(me.span(), "型引数は使えません"));
    }
    let mut attrs = item.attrs.iter().filter(|a| a.path().is_ident("share"));
    let Some(attr) = attrs.next() else {
        return Err(Error::new(me.span(), "#[share(変換先の型)] が必要です"));
    };
    if let Some(extra) = attrs.next() {
        return Err(Error::new_spanned(extra, "変換先は1つだけです。2つ目からは From を手で書いてください"));
    }
    attr.parse_args()
}

/// `names` は相手の項目。
fn expand(names: Vec<Ident>, item: DeriveInput) -> Result<Tokens> {
    let me = &item.ident;
    let Target { path, computed } = target(&item)?;
    let shown = path.segments.last().map(|s| s.ident.to_string()).unwrap_or_default();
    let exists = |name: &Ident| match names.contains(name) {
        true => Ok(()),
        false => Err(Error::new(name.span(), format!("{shown} に {} はありません", name.unraw()))),
    };

    let body = match &item.data {
        Data::Struct(data) => {
            let Fields::Named(fields) = &data.fields else {
                return Err(Error::new(me.span(), "名前付きの項目が必要です"));
            };
            let mut filled = HashSet::new();
            let mut fill = |name: &Ident| match filled.insert(name.clone()) {
                true => Ok(()),
                false => Err(Error::new(name.span(), format!("{} に入れるものが2つあります", name.unraw()))),
            };
            let mut steps = Vec::new();
            let mut values = Vec::new();
            for (i, (name, closure)) in computed.iter().enumerate() {
                exists(name)?;
                fill(name)?;
                let made = Ident::new(&format!("__share{i}"), Span::call_site());
                steps.push(quote!(let #made = { let make: fn(&#me) -> _ = #closure; make(&value) };));
                values.push(quote!(#name: #made));
            }
            // 名前を指定したものを先に見る。同じ名前の項目は、まだ埋まっていないときだけ写す
            let mut same = Vec::new();
            let mut copied = Vec::new();
            for field in &fields.named {
                let own = field.ident.as_ref().expect("名前付きの項目");
                match mark(&field.attrs)? {
                    Mark::Skip => {}
                    Mark::Same => same.push(own),
                    Mark::Named(name) => {
                        exists(&name)?;
                        fill(&name)?;
                        copied.push((name, own));
                    }
                }
            }
            for own in same {
                if names.contains(own) && fill(own).is_ok() {
                    copied.push((own.clone(), own));
                }
            }
            let missing: Vec<_> =
                names.iter().filter(|n| !filled.contains(n)).map(|n| n.unraw().to_string()).collect();
            if !missing.is_empty() {
                let text = format!("{shown} の {} に入れる項目がありません", missing.join("、"));
                return Err(Error::new_spanned(&path, text));
            }
            for (name, own) in copied {
                let value = quote!(value);
                // 型の間違いは、その項目の位置に表示する
                values.push(quote_spanned!(own.span()=> #name: ::core::convert::Into::into(#value.#own)));
            }
            // 項目を移す前に計算する
            quote! {
                #(#steps)*
                #path { #(#values,)* }
            }
        }
        Data::Enum(data) => {
            if let Some((name, _)) = computed.first() {
                return Err(Error::new(name.span(), "enum では、計算して入れる項目は使えません"));
            }
            let mut arms = Vec::new();
            for variant in &data.variants {
                let own = &variant.ident;
                if !matches!(variant.fields, Fields::Unit) {
                    return Err(Error::new(own.span(), "中身のない variant だけ使えます"));
                }
                let name = match mark(&variant.attrs)? {
                    Mark::Same => own.clone(),
                    Mark::Named(name) => name,
                    Mark::Skip => {
                        return Err(Error::new(own.span(), "variant は skip できません。写す先の名前を書いてください"));
                    }
                };
                exists(&name)?;
                arms.push(quote!(#me::#own => #path::#name));
            }
            quote!(match value { #(#arms,)* })
        }
        Data::Union(_) => return Err(Error::new(me.span(), "union は使えません")),
    };
    Ok(quote! {
        #[automatically_derived]
        #[allow(clippy::useless_conversion)]
        impl ::core::convert::From<#me> for #path {
            fn from(value: #me) -> Self {
                #body
            }
        }
    })
}
