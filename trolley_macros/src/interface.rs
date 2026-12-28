use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::{parse2, spanned::Spanned};

use crate::util;

fn generate_method(
    self_ty: &syn::Type,
    generics: &util::GenericsTokenStreams,
    info: util::ServiceMethodInfo,
) -> util::GeneratedMethod {
    let util::ServiceMethodInfo {
        name: method_name,
        sig_ident_span,
        args,
        mutness,
        asyncness,
        maybe_ret,
        struct_name: router_type_name,
    } = info;

    let util::GenericsTokenStreams {
        _generic_params: _,
        ty_generics,
        impl_generics,
        maybe_where_clause,
    } = generics;

    let maybe_mut = if mutness { Some(quote! {mut}) } else { None };

    let maybe_await = if asyncness {
        Some(quote! {.await})
    } else {
        None
    };

    let implemented_trait = if info.mutness {
        syn::Ident::new("ServiceMut", sig_ident_span)
    } else {
        syn::Ident::new("Service", sig_ident_span)
    };

    let (fields, types): (Vec<proc_macro2::Ident>, Vec<TokenStream>) = args.into_iter().unzip();

    let router_call_method = if mutness {
        syn::Ident::new("call_mut", sig_ident_span)
    } else {
        syn::Ident::new("call", sig_ident_span)
    };

    let call_params_struct = quote! {#[derive(Debug)]
    pub struct #router_type_name #impl_generics #maybe_where_clause {
        #( pub #fields: #types ),*
    }};

    let (service_impl, handle_method) = {
        let return_type = maybe_ret.map_or_else(|| quote! {()}, |ty| quote! {#ty});

        let service_trait_impl = quote! {
            impl #impl_generics ::trolley::#implemented_trait<#router_type_name #ty_generics> for #self_ty #maybe_where_clause {
                type Output = #return_type;

                async fn call (&#maybe_mut self, input: #router_type_name #ty_generics) -> #return_type {
                    let #router_type_name { #( #fields ),* } = input;
                    self.#method_name( #( #fields),* )#maybe_await
                }
            }
        };

        let handle_method = quote! {
            pub async fn #method_name(&self, #( #fields: #types, )*) ->
                ::std::result::Result<#return_type, ::trolley::router::CallError>
            {
                let input = #router_type_name { #( #fields ),* };
                self.inner.#router_call_method(input, self.dequeue_timeout, self.state_timeout, self.exec_timeout).await
            }
        };
        (service_trait_impl, handle_method)
    };

    util::GeneratedMethod {
        call_params_struct,
        service_impl,
        handle_method,
    }
}

// FUTURE: ensure this attriute only attached to one implementation for struct
pub(crate) fn interface(attr: &TokenStream, item: TokenStream, _allow_async: bool) -> TokenStream {
    if !attr.is_empty() {
        return quote_spanned!(attr.span() => compile_error!("service attribute does not take any arguments"));
    }

    let implementation: syn::ItemImpl = match parse2(item) {
        Ok(parsed) => parsed,
        Err(e) => return e.to_compile_error(),
    };

    // ensure inherent impl, not trait
    if let Some((path, _for)) = &implementation.trait_ {
        let mut pretty_path = format!("{}", quote! {#path});

        pretty_path.retain(|c| !c.is_whitespace());
        let error = format!(
            "service attribute may only be placed on inherent impl (found trait {})",
            // FIXME: this doesn't preserve source text, but path.source_text() doesn't give expected output (e.g. 'std::fmt::Debug' just gives 'std')
            quote! {#path}
        );
        return quote_spanned!(implementation.span()=> const _: () = {compile_error!(#error);};);
    }

    // filter methods, ensure only public
    let mut public_methods = implementation
        .items
        .iter()
        .filter_map(|i| match i {
            syn::ImplItem::Fn(fun) => {
                if matches!(fun.vis, syn::Visibility::Public(_)) {
                    Some(fun)
                } else {
                    None
                }
            }
            _ => None,
        })
        .peekable();

    let mut private_methods = implementation.items.iter().filter_map(|i| match i {
        syn::ImplItem::Fn(fun) => {
            if matches!(fun.vis, syn::Visibility::Restricted(_))
                || matches!(fun.vis, syn::Visibility::Inherited)
            {
                Some(fun)
            } else {
                None
            }
        }
        _ => None,
    });

    if private_methods.next().is_some() {
        return quote_spanned! { implementation.span() =>
            const _: () = { compile_error!("service interface may not contain non-public methods");};
        };
    }

    if public_methods.peek().is_none() {
        return quote_spanned! { implementation.span() =>
            const _: () = { compile_error!("service interface must have at least one public method");};
        };
    }

    // collect info from every method
    let mut method_infos = Vec::<util::ServiceMethodInfo>::new();
    for method in public_methods {
        let method_info = match util::extract_method_info(method) {
            Ok(info) => info,
            Err(e) => return e,
        };
        method_infos.push(method_info);
    }

    let self_ty = &*implementation.self_ty;

    let generics: util::GenericsTokenStreams = implementation.generics.clone().into();

    let mut impl_quotes: Vec<TokenStream> = Vec::new();

    let mut handle_methods: Vec<TokenStream> = Vec::new();
    // let mut registry: Vec<TokenStream> = Vec::new();

    // generate for each method:
    // - quoted callers with same signature as the original method
    // - argument struct containing same fields as method
    // - implementation of corresponding service trait for the type
    for info in method_infos {
        let util::GeneratedMethod {
            call_params_struct,
            service_impl,
            handle_method,
        } = generate_method(self_ty, &generics, info);

        // registry.push(registry_method);
        impl_quotes.push(call_params_struct);
        impl_quotes.push(service_impl);
        handle_methods.push(handle_method);
    }

    // emit:
    // - the original implementation
    // - registry macro that emits the callers for router handle to implement
    // - implementations of the service traits for every method on the type

    let handle_name = if let syn::Type::Path(tp) = &*implementation.self_ty {
        let mut segments = tp.path.segments.clone().into_iter().rev();
        let last_segment = segments.next().unwrap();
        let handle_name = util::make_handle_name(&last_segment.ident);

        let seg_idents = segments.map(|seg| seg.ident);

        quote! {
            #( #seg_idents::) * #handle_name
        }
    } else {
        return quote_spanned! { implementation.self_ty.span() =>
            const _: () = { compile_error!("service interface may only be applied to type paths");};
        };
    };

    quote! {

        #implementation

        #( #impl_quotes )*

        // TODO: generics here
        impl #handle_name {
            #( #handle_methods )*
        }
    }
}
