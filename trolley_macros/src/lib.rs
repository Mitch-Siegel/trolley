//! `trolley_macros` is the supporting crate containing code generation machinery to support
//! the `trolley` library. It implements code generation for automatic implementation of
//! `trolley::traits` traits on methods of a given type, as well as code generation to support
//! the spawning, runtime, life cycle, and interface with types designated as service providers (or `trolley::Router`s)

use proc_macro::TokenStream;

mod interface;
mod router;

pub(crate) mod util {
    use proc_macro2::{Span, TokenStream};
    use quote::{ToTokens, format_ident, quote, quote_spanned};

    use syn::spanned::Spanned;

    pub(crate) struct GeneratedMethod {
        pub call_params_struct: TokenStream,
        pub service_impl: TokenStream,
        pub handle_method: TokenStream,
    }

    impl From<syn::Generics> for GenericsTokenStreams {
        fn from(value: syn::Generics) -> Self {
            let (impl_generics, ty_generics, maybe_where_clause) = value.split_for_impl();
            Self {
                _generic_params: value.params.iter().map(ToTokens::to_token_stream).collect(),
                impl_generics: impl_generics.to_token_stream(),
                ty_generics: ty_generics.to_token_stream(),
                maybe_where_clause: maybe_where_clause.map(ToTokens::to_token_stream),
            }
        }
    }

    pub(crate) struct GenericsTokenStreams {
        pub _generic_params: Vec<TokenStream>,
        pub impl_generics: TokenStream,
        pub ty_generics: TokenStream,
        pub maybe_where_clause: Option<TokenStream>,
    }

    pub(crate) fn make_handle_name(ident: &syn::Ident) -> syn::Ident {
        format_ident!("{}Handle", ident)
    }

    pub(crate) struct ServiceMethodInfo {
        // pub method: &'a syn::ImplItemFn,
        pub name: TokenStream,
        pub sig_ident_span: Span,
        pub mutness: bool,
        pub asyncness: bool,
        pub args: Vec<(proc_macro2::Ident, proc_macro2::TokenStream)>,
        pub maybe_ret: Option<proc_macro2::TokenStream>,
        pub struct_name: syn::Ident,
    }

    fn extract_info_from_arg(arg: &syn::FnArg) -> Result<(syn::Ident, syn::Type), TokenStream> {
        match arg {
            syn::FnArg::Typed(pat_type) => match *pat_type.pat.clone() {
                syn::Pat::Ident(pat_ident) => Ok((pat_ident.ident, *pat_type.ty.clone())),
                _ => Err(
                    quote_spanned!(arg.span()=> compile_error!("unsupported argument pattern");),
                ),
            },
            syn::FnArg::Receiver(_) => Err(
                quote_spanned!(arg.span()=> compile_error!("all arguments after first must be typed");),
            ),
        }
    }

    fn extract_info_from_first_arg(arg: &syn::FnArg) -> Result<bool, TokenStream> {
        match arg {
            syn::FnArg::Receiver(receiver) => match &receiver.kind {
                syn::ReceiverKind::Reference(_, _, mutability) => Ok(mutability.is_some()),
                syn::ReceiverKind::Typed(_, _) | syn::ReceiverKind::Value | _ => Err(
                    quote_spanned!(arg.span()=>compile_error!("first argument must be &self or &mut self");),
                ),
            },
            syn::FnArg::Typed(_) => Err(
                quote_spanned!(arg.span()=> compile_error!("first argument must be &self or &mut self");),
            ),
        }
    }

    fn to_pascal_case(s: &str) -> String {
        let mut pascal = String::with_capacity(s.len());

        let mut next_cap = true;
        for c in s.chars() {
            if c.is_alphabetic() {
                if next_cap {
                    pascal.push_str(&c.to_uppercase().to_string());
                    next_cap = false;
                } else {
                    pascal.push(c);
                }
            } else if c.is_numeric() {
                pascal.push(c);
            } else {
                next_cap = true;
            }
        }
        pascal
    }

    pub(crate) fn extract_method_info(
        method: &syn::ImplItemFn,
    ) -> Result<ServiceMethodInfo, TokenStream> {
        let method_name = &method.sig.ident;

        let mut inputs = method.sig.inputs.iter();
        let mutness = inputs.next().map_or_else(|| Err(quote_spanned!(method.sig.inputs.span()=>compile_error!("first argument must be &self or &mut self");)),
     extract_info_from_first_arg)?;

        // extract args, skip &self
        let mut syn_args = Vec::<(syn::Ident, syn::Type)>::new();
        for arg in inputs {
            syn_args.push(extract_info_from_arg(arg)?);
        }

        let args: Vec<(proc_macro2::Ident, proc_macro2::TokenStream)> = syn_args
            .into_iter()
            .map(|(ident, ty)| (ident, quote! {#ty}))
            .collect();

        // generate struct name from method name
        let struct_name_string = to_pascal_case(&method_name.to_string());
        let struct_name = syn::Ident::new(&struct_name_string, method.sig.ident.span());

        // extract output and error types
        let maybe_ret: Option<proc_macro2::TokenStream> = match &method.sig.output {
            syn::ReturnType::Type(_, ty) => match ty.as_ref() {
                syn::Type::Path(_) | syn::Type::Tuple(_) => Some(quote! {#ty}),
                _ => {
                    return Err(
                        quote_spanned!(ty.span() => compile_error!("unsupported return type")),
                    );
                }
            },
            syn::ReturnType::Default => None,
        };

        let method_name = &method.sig.ident;

        Ok(ServiceMethodInfo {
            name: quote! {#method_name},
            sig_ident_span: method.sig.ident.span(),
            args,
            mutness,
            asyncness: method.sig.asyncness.is_some(),
            maybe_ret,
            struct_name,
        })
    }
}

/// Procedural macro attribute for turning methods of a given type into `trolley::Service` and `trolley::ServiceMut` implementations
/// for each method.
///
/// This macro scans all functions in an inherent implementation, and does the following:
/// 1. Requires all methods to be pub and take a `&self` or `&mut self` receiver, so they can be turned into `trolley::Service` or `trolley::ServiceMut` implementations respectively
/// 2. Collects all non-`self` arguments to the function and generates a CamelCase-named struct containing them by name
/// 3. Generates an implementation of the appropriate `trolley` service trait over the CamelCase-named struct
///
///
/// For example,
/// ```ignore
/// #[trolley::interface]
/// impl MyState {
///     pub async fn foo(&self, a: u8, b: i8) -> Option<usize> {
///         [...]
///     }
/// }
/// ```
///
/// generates a
/// ```ignore
/// pub struct Foo {
///     pub a: u8,
///     pub b: i8
/// }
/// ```
///
/// and
/// ```ignore
/// impl trolley::Service<Foo> for MyState {
///     type Output = Option<usize>;
///
///     async fn call(&self, input: Foo) -> Option<usize> {
///         let Foo {
///             a,
///             b,
///         } = input;
///         self.foo(a, b).await
///     }
/// }
/// ```
///
#[proc_macro_attribute]
pub fn interface(attribute_args: TokenStream, item: TokenStream) -> TokenStream {
    interface::interface(&attribute_args.into(), item.into(), true).into()
}

/// Procedural macro derivation for the `trolley::Router` trait
#[proc_macro_derive(Router, attributes(router_events, params))]
pub fn router(item: TokenStream) -> TokenStream {
    router::router(item.into()).into()
}
