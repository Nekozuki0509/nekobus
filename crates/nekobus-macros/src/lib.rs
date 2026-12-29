//! `#[derive(Share)]`。使い方は `nekobus` を参照。

use proc_macro::TokenStream;
use proc_macro2::TokenStream as Tokens;
use quote::{quote, quote_spanned};
use syn::{
    Attribute, Data, DeriveInput, Error, ExprClosure, Fields, Ident, Path, Result, Token,
    ext::IdentExt,
    parse::{Parse, ParseStream},
    parse_macro_input,
};

/// 自分の型から、他のモジュールに見せる型への `From` を作る。
#[proc_macro_derive(Share, attributes(share))]
pub fn share(item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as DeriveInput);
    expand(item).unwrap_or_else(|e| e.to_compile_error()).into()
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

/// 項目や variant に付けたもの。`None` は写さない。
fn target_name(attrs: &[Attribute], own: &Ident) -> Result<Option<Ident>> {
    let mut found = Some(own.clone());
    let mut attrs = attrs.iter().filter(|a| a.path().is_ident("share"));
    if let Some(attr) = attrs.next() {
        let name = attr.parse_args_with(Ident::parse_any)?;
        found = (name != "skip").then_some(name);
    }
    match attrs.next() {
        Some(extra) => Err(Error::new_spanned(extra, "#[share(..)] は1つだけです")),
        None => Ok(found),
    }
}

fn expand(item: DeriveInput) -> Result<Tokens> {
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
    let Target { path, computed } = attr.parse_args()?;

    let body = match &item.data {
        Data::Struct(data) => {
            let Fields::Named(fields) = &data.fields else {
                return Err(Error::new(me.span(), "名前付きの項目が必要です"));
            };
            let mut copied = Vec::new();
            let value = quote!(value);
            for field in &fields.named {
                let own = field.ident.as_ref().expect("名前付きの項目");
                if let Some(name) = target_name(&field.attrs, own)? {
                    // 間違いは、その項目の位置に表示する
                    copied.push(quote_spanned!(name.span()=> #name: ::core::convert::Into::into(#value.#own)));
                }
            }
            let names = computed.iter().map(|(name, _)| name);
            let steps = computed.iter().enumerate().map(|(i, (name, closure))| {
                let made = Ident::new(&format!("__share{i}"), name.span());
                quote!(let #made = { let make: fn(&#me) -> _ = #closure; make(&value) };)
            });
            let made = (0..computed.len()).map(|i| Ident::new(&format!("__share{i}"), computed[i].0.span()));
            // 項目を移す前に計算する
            quote! {
                #(#steps)*
                #path { #(#copied,)* #(#names: #made,)* }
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
                let Some(name) = target_name(&variant.attrs, own)? else {
                    return Err(Error::new(own.span(), "variant は skip できません。写す先の名前を書いてください"));
                };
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
