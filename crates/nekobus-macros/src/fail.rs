//! `#[derive(Refusal)]` と `#[derive(TxError)]`。

use proc_macro2::TokenStream as Tokens;
use quote::quote;
use syn::{Data, DeriveInput, Error, Fields, Ident, Result, Type, ext::IdentExt};

use crate::typed::snake;

fn plain(item: &DeriveInput) -> Result<()> {
    match item.generics.params.is_empty() {
        true => Ok(()),
        false => Err(Error::new(item.ident.span(), "型引数は使えません")),
    }
}

pub fn refusal(item: DeriveInput) -> Result<Tokens> {
    plain(&item)?;
    let me = &item.ident;
    let constructors = match &item.data {
        Data::Enum(data) => data.variants.iter().map(constructor).collect(),
        _ => Vec::new(),
    };
    Ok(quote! {
        #[automatically_derived]
        impl ::core::convert::From<#me> for ::nekobus::Fail<#me> {
            fn from(reason: #me) -> Self {
                Self::Refused(reason)
            }
        }
        #[automatically_derived]
        #[allow(dead_code)]
        impl #me {
            #(#constructors)*
        }
    })
}

/// `NotFound { id: String }` → `Refusal::not_found(id)`
fn constructor(variant: &syn::Variant) -> Tokens {
    let own = &variant.ident;
    let name = snake(&own.unraw().to_string());
    // `Type` → `r#type`
    let name = match syn::parse_str::<Ident>(&name) {
        Ok(_) => Ident::new(&name, own.span()),
        Err(_) => Ident::new_raw(&name, own.span()),
    };
    let names: Vec<Ident> = variant
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            f.ident
                .clone()
                .unwrap_or_else(|| Ident::new(&format!("value{i}"), own.span()))
        })
        .collect();
    // 文字列だけは &str も受け取る。数値などまで広げると、`5` のような値の型が決まらなくなる
    let (types, values): (Vec<_>, Vec<_>) = variant
        .fields
        .iter()
        .zip(&names)
        .map(|(f, name)| match &f.ty {
            Type::Path(p) if p.path.segments.last().is_some_and(|s| s.ident == "String") => (
                quote!(impl ::core::convert::Into<::std::string::String>),
                quote!(::core::convert::Into::into(#name)),
            ),
            ty => (quote!(#ty), quote!(#name)),
        })
        .unzip();
    let made = match &variant.fields {
        Fields::Named(_) => {
            // `let` で受けてから省略形で詰める。`have: have` と書くと、使う側で clippy の警告になる
            quote!({ #(let #names = #values;)* Self::#own { #(#names),* } })
        }
        Fields::Unnamed(_) => quote!(Self::#own(#(#values),*)),
        Fields::Unit => quote!(Self::#own),
    };
    let doc = format!(
        "[`Self::{}`] を理由に断る。`Err(..)` や `ok_or_else` に、そのまま渡せる。",
        own.unraw()
    );
    quote! {
        #[doc = #doc]
        pub fn #name(#(#names: #types),*) -> ::nekobus::Fail<Self> {
            ::nekobus::Fail::Refused(#made)
        }
    }
}

pub fn tx_error(item: DeriveInput) -> Result<Tokens> {
    plain(&item)?;
    let me = &item.ident;
    let Data::Enum(data) = &item.data else {
        return Err(Error::new(me.span(), "起こり得る失敗を並べた enum に付けます"));
    };
    let mut internal = false;
    let mut impls = Vec::new();
    for variant in &data.variants {
        let name = &variant.ident;
        let ty = match &variant.fields {
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => &fields.unnamed[0].ty,
            _ => {
                let text = format!("{name}(withdraw::Refusal) のように、断る理由の型を1つだけ入れてください");
                return Err(Error::new(name.span(), text));
            }
        };
        if name == "Internal" {
            internal = true;
            impls.push(quote! {
                #[automatically_derived]
                impl ::core::convert::From<#ty> for #me {
                    fn from(error: #ty) -> Self {
                        Self::Internal(error)
                    }
                }
            });
            continue;
        }
        impls.push(quote! {
            #[automatically_derived]
            impl ::core::convert::From<#ty> for #me {
                fn from(reason: #ty) -> Self {
                    Self::#name(reason)
                }
            }
            #[automatically_derived]
            impl ::core::convert::From<::nekobus::Fail<#ty>> for #me {
                fn from(fail: ::nekobus::Fail<#ty>) -> Self {
                    match fail {
                        ::nekobus::Fail::Refused(reason) => Self::#name(reason),
                        ::nekobus::Fail::Internal(error) => Self::Internal(error),
                    }
                }
            }
        });
    }
    if !internal {
        return Err(Error::new(me.span(), "内部の問題を入れる Internal(anyhow::Error) が必要です"));
    }
    Ok(quote! {
        #(#impls)*
        #[automatically_derived]
        impl ::nekobus::TxError for #me {
            fn internal(&self) -> ::core::option::Option<&::nekobus::__private::Error> {
                match self {
                    Self::Internal(error) => ::core::option::Option::Some(error),
                    #[allow(unreachable_patterns)]
                    _ => ::core::option::Option::None,
                }
            }
        }
    })
}
