//! `#[derive(Refusal)]` と `#[derive(TxError)]`。

use proc_macro2::TokenStream as Tokens;
use quote::quote;
use syn::{Data, DeriveInput, Error, Fields, Result};

fn plain(item: &DeriveInput) -> Result<()> {
    match item.generics.params.is_empty() {
        true => Ok(()),
        false => Err(Error::new(item.ident.span(), "型引数は使えません")),
    }
}

pub fn refusal(item: DeriveInput) -> Result<Tokens> {
    plain(&item)?;
    let me = &item.ident;
    Ok(quote! {
        #[automatically_derived]
        impl ::core::convert::From<#me> for ::nekobus::Fail<#me> {
            fn from(reason: #me) -> Self {
                Self::Refused(reason)
            }
        }
    })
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
