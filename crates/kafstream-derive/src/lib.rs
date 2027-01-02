//! `Key`, `Json`, `Row`, `Stores` and `Split`. Use them through the `kafstream` crate.

use proc_macro::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::spanned::Spanned;
use syn::{
    Attribute, Data, DataStruct, DeriveInput, Error, Fields, Ident, LitStr, Type,
    parse_macro_input, parse_quote,
};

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
            fn write_part(&self, out: &mut ::kafstream::bytes::BytesMut) {
                ::kafstream::Key::write_part(&self.#member, out)
            }
            fn read_part(input: &mut &[u8]) -> ::kafstream::Result<Self> {
                Ok(Self { #member: ::kafstream::Key::read_part(input)? })
            }
            fn write(&self, out: &mut ::kafstream::bytes::BytesMut) {
                ::kafstream::Key::write(&self.#member, out)
            }
            fn read(bytes: &[u8]) -> ::kafstream::Result<Self> {
                Ok(Self { #member: ::kafstream::Key::read(bytes)? })
            }
            fn schema() -> ::kafstream::KeySchema {
                <#ty as ::kafstream::Key>::schema()
            }
        }
    } else {
        quote! {
            fn write_part(&self, out: &mut ::kafstream::bytes::BytesMut) {
                #(::kafstream::Key::write_part(&self.#members, out);)*
            }
            fn read_part(input: &mut &[u8]) -> ::kafstream::Result<Self> {
                Ok(Self { #(#members: ::kafstream::Key::read_part(input)?,)* })
            }
            fn schema() -> ::kafstream::KeySchema {
                ::kafstream::KeySchema::Struct(vec![#(<#types as ::kafstream::Key>::schema()),*])
            }
        }
    };
    Ok(quote! {
        #[automatically_derived]
        impl #generics ::kafstream::Key for #name #ty_generics #clause {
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
        impl #generics ::kafstream::Value for #name #ty_generics #clause {
            fn write(&self, out: &mut ::kafstream::bytes::BytesMut) {
                ::kafstream::__json::write(self, out)
            }
            fn read(bytes: &[u8]) -> ::kafstream::Result<Self> {
                ::kafstream::__json::read(bytes)
            }
            fn schema() -> ::kafstream::ValueSchema {
                ::kafstream::__json::schema::<Self>()
            }
            fn bare(bytes: &[u8]) -> &[u8] {
                ::kafstream::__json::bare(bytes)
            }
            fn json_schema() -> ::std::option::Option<::std::string::String> {
                #[allow(unused_imports)]
                use ::kafstream::__json::{WithSchema as _, WithoutSchema as _};
                (&::kafstream::__json::Probe::<Self>::new()).json_schema()
            }
        }
    }
    .into()
}

/// Makes a type a value that is Avro in topics. It also has to be `Serialize`, `Deserialize` and `apache_avro::AvroSchema`.
#[proc_macro_derive(Avro)]
pub fn avro(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    if !input.generics.params.is_empty() {
        let error = Error::new_spanned(
            &input.generics,
            "an Avro type has one schema, so it cannot be generic",
        );
        return error.into_compile_error().into();
    }
    let short = name.to_string();
    quote! {
        #[automatically_derived]
        impl ::kafstream::Value for #name {
            const OWN_FORMAT: bool = true;
            fn write(&self, out: &mut ::kafstream::bytes::BytesMut) {
                ::kafstream::__avro::save(self, out)
            }
            fn read(bytes: &[u8]) -> ::kafstream::Result<Self> {
                ::kafstream::__avro::load(bytes)
            }
            fn schema() -> ::kafstream::ValueSchema {
                ::kafstream::ValueSchema::Avro(#short.into())
            }
            fn write_topic(&self, out: &mut ::kafstream::bytes::BytesMut) {
                let of = <Self as ::kafstream::Value>::avro_type().expect("defined right here");
                ::kafstream::__avro::write(of, self, out)
            }
            fn read_topic(
                bytes: &[u8],
                headers: ::kafstream::__avro::HeadersRef<'_>,
                schemas: &::kafstream::__avro::Schemas,
            ) -> ::kafstream::Result<Self> {
                let of = <Self as ::kafstream::Value>::avro_type().expect("defined right here");
                ::kafstream::__avro::read(of, bytes, headers, schemas)
            }
            fn avro_type() -> ::std::option::Option<&'static ::kafstream::__avro::Type> {
                static TYPE: ::std::sync::OnceLock<::kafstream::__avro::Type> = ::std::sync::OnceLock::new();
                ::std::option::Option::Some(TYPE.get_or_init(::kafstream::__avro::Type::of::<#name>))
            }
        }
    }
    .into()
}

/// Makes a struct the state of a `Processor`. Its fields are `State<T>` and `Map<K, V>`.
#[proc_macro_derive(Stores, attributes(store))]
pub fn stores(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    derive_stores(input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

#[derive(Default)]
struct StoreAttributes {
    name: Option<LitStr>,
    per_partition: bool,
    wake: bool,
    new: bool,
}

impl StoreAttributes {
    fn parse(attributes: &[Attribute], on_field: bool) -> syn::Result<Self> {
        let mut out = Self::default();
        for a in attributes.iter().filter(|a| a.path().is_ident("store")) {
            a.parse_nested_meta(|meta| {
                if meta.path.is_ident("name") {
                    out.name = Some(meta.value()?.parse()?);
                } else if on_field && meta.path.is_ident("per_partition") {
                    out.per_partition = true;
                } else if on_field && meta.path.is_ident("wake") {
                    out.wake = true;
                } else if on_field && meta.path.is_ident("new") {
                    out.new = true;
                } else {
                    return Err(meta.error(match on_field {
                        true => "only `name = \"..\"`, `per_partition`, `wake` and `new` are possible here",
                        false => "only `name = \"..\"` is possible here",
                    }));
                }
                Ok(())
            })?;
        }
        Ok(out)
    }
}

fn derive_stores(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let fields = match &input.data {
        Data::Struct(DataStruct {
            fields: Fields::Named(fields),
            ..
        }) if !fields.named.is_empty() => &fields.named,
        _ => {
            return Err(Error::new_spanned(
                name,
                "the state of a processor is a struct with named fields, because their names are those of the stores",
            ));
        }
    };
    let prefix = match StoreAttributes::parse(&input.attrs, false)?.name {
        Some(name) => name.value(),
        None => snake_case(name),
    };
    let mut declared = Vec::new();
    let mut shared = Vec::new();
    for (i, f) in fields.iter().enumerate() {
        let ty = &f.ty;
        let StoreAttributes {
            name,
            per_partition,
            wake,
            new,
        } = StoreAttributes::parse(&f.attrs, true)?;
        if per_partition {
            shared.push((i, f));
        }
        let full_name = name.is_some();
        let name = match (name, &f.ident) {
            (Some(name), _) => name.value(),
            (None, Some(field)) => field.unraw().to_string(),
            (None, None) => unreachable!("the fields have names"),
        };
        declared.push(quote_spanned! {ty.span()=>
            <#ty as ::kafstream::__derive::Field>::declare::<__K>(
                to,
                ::kafstream::__derive::Options {
                    name: #name,
                    full_name: #full_name,
                    per_partition: #per_partition,
                    wake: #wake,
                    new: #new,
                },
            );
        });
    }
    let idents: Vec<_> = fields.iter().map(|f| &f.ident).collect();
    let (generics, ty_generics, clause) = input.generics.split_for_impl();
    // A private projection per derive. Its parameters are actual field types, not the generics
    // of the original struct (some may only occur in keyed fields).
    let mut projection = quote!();
    let partition = if shared.is_empty() {
        quote! {
            type Partition = ();
            fn take_partition(_: &mut ::kafstream::__derive::Access<'_, '_>) {}
            fn return_partition(_: (), _: &mut ::kafstream::__derive::Access<'_, '_>) {}
        }
    } else {
        let vars: Vec<_> = shared.iter().map(|(i, _)| format_ident!("F{i}")).collect();
        let vis = shared.iter().map(|(_, f)| &f.vis);
        let fields: Vec<_> = shared.iter().map(|(_, f)| &f.ident).collect();
        let types = shared.iter().map(|(_, f)| &f.ty);
        let indices: Vec<_> = shared.iter().map(|(i, _)| i).collect();
        projection = quote! {
            pub struct __Partition<#(#vars),*> { #(#vis #fields: #vars,)* }
        };
        quote! {
            type Partition = __Partition<#(#types),*>;
            fn take_partition(from: &mut ::kafstream::__derive::Access<'_, '_>) -> Self::Partition {
                __Partition { #(#fields: ::kafstream::__derive::Field::take(&mut from.at(#indices)),)* }
            }
            fn return_partition(state: Self::Partition, to: &mut ::kafstream::__derive::Access<'_, '_>) {
                #(::kafstream::__derive::Field::give_back(state.#fields, &mut to.at(#indices));)*
            }
        }
    };
    Ok(quote! {
      const _: () = {
        #projection
        #[automatically_derived]
        impl #generics ::kafstream::Stores for #name #ty_generics #clause {
            #partition
            fn declare<__K: ::kafstream::Key>(to: &mut ::kafstream::__derive::Declare<'_>) {
                to.name(#prefix);
                #(#declared)*
            }
            fn take(from: &mut ::kafstream::__derive::Access<'_, '_>) -> Self {
                Self { #(#idents: ::kafstream::__derive::Field::take(from),)* }
            }
            fn give_back(self, to: &mut ::kafstream::__derive::Access<'_, '_>) {
                #(::kafstream::__derive::Field::give_back(self.#idents, to);)*
            }
        }
      };
    })
}

/// Makes a struct a row: each field is a column, for sinks that write tables.
#[proc_macro_derive(Row, attributes(row))]
pub fn row(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    derive_row(input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

#[derive(Default)]
struct RowAttributes {
    name: Option<LitStr>,
    convert: Option<Type>,
    json: bool,
    skip: bool,
}

impl RowAttributes {
    fn parse(attributes: &[Attribute]) -> syn::Result<Self> {
        let mut out = Self::default();
        for a in attributes.iter().filter(|a| a.path().is_ident("row")) {
            a.parse_nested_meta(|meta| {
                if meta.path.is_ident("name") {
                    out.name = Some(meta.value()?.parse()?);
                } else if meta.path.is_ident("as") {
                    out.convert = Some(meta.value()?.parse::<LitStr>()?.parse()?);
                } else if meta.path.is_ident("json") {
                    out.json = true;
                } else if meta.path.is_ident("skip") {
                    out.skip = true;
                } else {
                    return Err(meta.error(
                        "only `name = \"..\"`, `as = \"..\"`, `json` and `skip` are possible here",
                    ));
                }
                Ok(())
            })?;
            if out.json && out.convert.is_some()
                || out.skip && (out.json || out.convert.is_some() || out.name.is_some())
            {
                return Err(Error::new_spanned(a, "these do not go together"));
            }
        }
        Ok(out)
    }
}

fn derive_row(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let error = |message| Err(Error::new_spanned(name, message));
    let Data::Struct(DataStruct { fields, .. }) = &input.data else {
        return error("only structs can be rows");
    };
    if matches!(fields, Fields::Unnamed(f) if f.unnamed.len() != 1) {
        return error("the fields need names, because they are the names of the columns");
    }
    let (mut columns, mut writes, mut bounds, mut complete) = (vec![], vec![], vec![], true);
    for (field, member) in fields.iter().zip(fields.members()) {
        let attributes = RowAttributes::parse(&field.attrs)?;
        if attributes.skip {
            complete = false;
            continue;
        }
        let ty = &field.ty;
        let column = match (&attributes.name, &field.ident) {
            (Some(name), _) => Some(name.value()),
            (None, Some(ident)) => Some(ident.unraw().to_string()),
            (None, None) => None,
        };
        let label = column.clone().unwrap_or_default();
        let column = match column {
            Some(name) => quote!(::core::option::Option::Some(#name)),
            None => quote!(::core::option::Option::None),
        };
        if attributes.json {
            bounds.push(quote!(__D: ::kafstream::row::AcceptsJson));
            columns.push(quote!(::kafstream::row::AcceptsJson::json_column(to, #column);));
            writes.push(quote!(::kafstream::row::AcceptsJson::put_json(to, &self.#member)?;));
            continue;
        }
        let stored = attributes.convert.as_ref().unwrap_or(ty);
        let accepts = quote_spanned!(stored.span()=> ::kafstream::row::Accepts<#stored>);
        bounds.push(quote!(__D: #accepts));
        columns.push(quote!(<__D as #accepts>::column(to, #column);));
        writes.push(if attributes.convert.is_some() {
            quote! {
                let value = ::kafstream::row::convert::<#ty, #stored>(&self.#member, #label)?;
                <__D as #accepts>::put(to, &value)?;
            }
        } else {
            quote!(<__D as #accepts>::put(to, &self.#member)?;)
        });
    }
    if columns.is_empty() {
        return error("a row needs at least one column");
    }
    let (_, ty_generics, _) = input.generics.split_for_impl();
    let mut generics = input.generics.clone();
    generics.params.push(parse_quote!(__D));
    let mut field_generics = generics.clone();
    let clause = generics.make_where_clause();
    for bound in bounds {
        clause.predicates.push(parse_quote!(#bound));
    }
    // In a list or in another struct. A struct like `CustomerId(String)` is like its field there too.
    let transparent = matches!(fields, Fields::Unnamed(_))
        .then(|| fields.iter().next())
        .flatten();
    let field = match transparent {
        Some(inner) => {
            let attributes = RowAttributes::parse(&inner.attrs)?;
            let ty = &inner.ty;
            let stored = attributes.convert.as_ref().unwrap_or(ty);
            // JSON has no type of its own in lists.
            (!attributes.json && attributes.name.is_none()).then(|| {
                let clause = field_generics.make_where_clause();
                clause
                    .predicates
                    .push(parse_quote!(#stored: ::kafstream::row::Field<__D>));
                let (generics, _, clause) = field_generics.split_for_impl();
                let write = match attributes.convert.is_some() {
                    true => quote! {
                        let value = ::kafstream::row::convert::<#ty, #stored>(&self.0, "")?;
                        ::kafstream::row::Field::write_field(&value, to)
                    },
                    false => quote!(::kafstream::row::Field::write_field(&self.0, to)),
                };
                quote! {
                    #[automatically_derived]
                    impl #generics ::kafstream::row::Field<__D> for #name #ty_generics #clause {
                        fn describe(to: &mut __D) {
                            <#stored as ::kafstream::row::Field<__D>>::describe(to)
                        }
                        fn write_field(&self, to: &mut __D) -> ::kafstream::Result<()> {
                            #write
                        }
                    }
                }
            })
        }
        None => {
            let clause = field_generics.make_where_clause();
            clause
                .predicates
                .push(parse_quote!(__D: ::kafstream::row::AcceptsRow));
            clause
                .predicates
                .push(parse_quote!(Self: ::kafstream::Row<__D>));
            let (generics, _, clause) = field_generics.split_for_impl();
            Some(quote! {
                #[automatically_derived]
                impl #generics ::kafstream::row::Field<__D> for #name #ty_generics #clause {
                    fn describe(to: &mut __D) {
                        ::kafstream::row::AcceptsRow::describe_row::<Self>(to)
                    }
                    fn write_field(&self, to: &mut __D) -> ::kafstream::Result<()> {
                        ::kafstream::row::AcceptsRow::write_row(to, self)
                    }
                }
            })
        }
    };
    let (generics, _, clause) = generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #generics ::kafstream::Row<__D> for #name #ty_generics #clause {
            const COMPLETE: bool = #complete;
            fn columns(to: &mut __D) {
                #(#columns)*
            }
            fn write_columns(&self, to: &mut __D) -> ::kafstream::Result<()> {
                #(#writes)*
                Ok(())
            }
        }
        #field
    })
}

/// Makes an enum the output of a step that sends to several streams.
#[proc_macro_derive(Split)]
pub fn split(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    derive_split(input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn derive_split(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let (name, vis) = (&input.ident, &input.vis);
    let cases = match &input.data {
        Data::Enum(e) if !e.variants.is_empty() => &e.variants,
        _ => return Err(Error::new_spanned(name, "only enums can be split")),
    };
    if !input.generics.params.is_empty() {
        let message = "enums with parameters cannot be split";
        return Err(Error::new_spanned(&input.generics, message));
    }
    let (mut idents, mut fields, mut types, mut patterns, mut values) =
        (vec![], vec![], vec![], vec![], vec![]);
    for case in cases {
        let ident = &case.ident;
        let field = snake_case(ident);
        // Such as `r#type`.
        fields.push(match syn::parse_str::<Ident>(&field) {
            Ok(_) => Ident::new(&field, ident.span()),
            Err(_) => Ident::new_raw(&field, ident.span()),
        });
        match &case.fields {
            Fields::Unit => {
                types.push(quote!(()));
                patterns.push(quote!(#name::#ident));
                values.push(quote!(()));
            }
            Fields::Unnamed(f) if f.unnamed.len() == 1 => {
                let ty = &f.unnamed[0].ty;
                types.push(quote!(#ty));
                patterns.push(quote!(#name::#ident(value)));
                values.push(quote!(value));
            }
            _ => {
                let message = "a case has one value or none, such as `Valid(Order)`";
                return Err(Error::new_spanned(case, message));
            }
        }
        idents.push(ident.to_string());
    }
    let streams = format_ident!("{name}Streams");
    let doc = format!("The streams of the cases of [`{name}`].");
    let ports: Vec<_> = (0..fields.len())
        .map(|i| format_ident!("port_{i}"))
        .collect();
    Ok(quote! {
        #[doc = #doc]
        #vis struct #streams<'t, K> {
            #(#vis #fields: ::kafstream::Stream<'t, K, #types>,)*
        }
        #[automatically_derived]
        impl ::kafstream::Split for #name {
            type Streams<'t, K: ::kafstream::Key> = #streams<'t, K>;
            fn split<K: ::kafstream::Key>(
                from: ::kafstream::__derive::Splitter<'_, K, Self>,
            ) -> #streams<'_, K> {
                #(let (#fields, #ports) = from.output(#idents);)*
                from.route(move |case, route| match case {
                    #(#patterns => #ports.send(#values, route),)*
                });
                #streams { #(#fields),* }
            }
        }
    })
}

/// `NewPages` becomes `new_pages`.
fn snake_case(name: &Ident) -> String {
    let mut out = String::new();
    for c in name.unraw().to_string().chars() {
        if c.is_uppercase() && !out.is_empty() {
            out.push('_');
        }
        out.extend(c.to_lowercase());
    }
    out
}
