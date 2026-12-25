//! `#[derive(Key)]` and `#[derive(Json)]`. Use them through the `kstreams` crate.

use proc_macro::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Error, Fields, parse_macro_input};

/// Makes a struct a key. All of its fields have to be keys.
#[proc_macro_derive(Key)]
pub fn key(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    derive_key(input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn derive_key(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let fields = match &input.data {
        Data::Struct(s) if !s.fields.is_empty() => &s.fields,
        _ => {
            return Err(Error::new_spanned(
                name,
                "only structs with fields can be keys",
            ));
        }
    };
    let members: Vec<_> = fields.members().collect();
    let types: Vec<_> = fields.iter().map(|f| &f.ty).collect();
    let (generics, ty_generics, clause) = input.generics.split_for_impl();
    // A struct with one field looks like that field.
    let body = if let ([member], [ty]) = (&members[..], &types[..]) {
        quote! {
            fn write_part(&self, out: &mut ::kstreams::bytes::BytesMut) {
                ::kstreams::Key::write_part(&self.#member, out)
            }
            fn read_part(input: &mut &[u8]) -> ::kstreams::Result<Self> {
                Ok(Self { #member: ::kstreams::Key::read_part(input)? })
            }
            fn write(&self, out: &mut ::kstreams::bytes::BytesMut) {
                ::kstreams::Key::write(&self.#member, out)
            }
            fn read(bytes: &[u8]) -> ::kstreams::Result<Self> {
                Ok(Self { #member: ::kstreams::Key::read(bytes)? })
            }
            fn schema() -> ::kstreams::KeySchema {
                <#ty as ::kstreams::Key>::schema()
            }
        }
    } else {
        quote! {
            fn write_part(&self, out: &mut ::kstreams::bytes::BytesMut) {
                #(::kstreams::Key::write_part(&self.#members, out);)*
            }
            fn read_part(input: &mut &[u8]) -> ::kstreams::Result<Self> {
                Ok(Self { #(#members: ::kstreams::Key::read_part(input)?,)* })
            }
            fn schema() -> ::kstreams::KeySchema {
                ::kstreams::KeySchema::Struct(vec![#(<#types as ::kstreams::Key>::schema()),*])
            }
        }
    };
    Ok(quote! {
        #[automatically_derived]
        impl #generics ::kstreams::Key for #name #ty_generics #clause {
            #body
        }
    })
}

/// Makes a type a value that is stored as JSON. It also has to be `Serialize` and `Deserialize`.
#[proc_macro_derive(Json)]
pub fn json(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    if let Data::Struct(s) = &input.data
        && matches!(s.fields, Fields::Unit)
    {
        let error = Error::new_spanned(name, "a struct without fields has nothing to store");
        return error.into_compile_error().into();
    }
    let (generics, ty_generics, clause) = input.generics.split_for_impl();
    quote! {
        #[automatically_derived]
        impl #generics ::kstreams::Value for #name #ty_generics #clause {
            fn write(&self, out: &mut ::kstreams::bytes::BytesMut) {
                ::kstreams::__json::write(self, out)
            }
            fn read(bytes: &[u8]) -> ::kstreams::Result<Self> {
                ::kstreams::__json::read(bytes)
            }
            fn schema() -> ::kstreams::ValueSchema {
                ::kstreams::__json::schema::<Self>()
            }
        }
    }
    .into()
}
