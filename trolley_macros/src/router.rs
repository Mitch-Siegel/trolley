use proc_macro2::TokenStream;
use quote::quote;
use syn::{WhereClause, parse2};

use crate::util;

pub(crate) fn router(item: TokenStream) -> TokenStream {
    let input: syn::DeriveInput = match parse2(item) {
        Ok(parsed) => parsed,
        Err(e) => return e.to_compile_error(),
    };

    let syn::DeriveInput {
        attrs: _,
        vis: _,
        ident,
        generics,
        data: _,
    } = input;

    let (_impl_generics, ty_generics, _wheres) = generics.split_for_impl();

    let mut notif_generics = generics.clone();
    notif_generics.make_where_clause().predicates.push(
        syn::parse_quote! {for<'__trolley_lt> #ident #ty_generics: ::trolley::NotificationHandler},
    );

    let (_, _, notif_where) = notif_generics.split_for_impl();

    let generics_streams: util::GenericsTokenStreams = generics.into();

    let handle = generate_handle(
        &generics_streams,
        notif_where,
        &ident,
        &util::make_handle_name(&ident),
    );

    let util::GenericsTokenStreams {
        _generic_params: _,
        impl_generics,
        ty_generics,
        maybe_where_clause,
    } = generics_streams;

    quote! {
        impl #impl_generics ::trolley::Router for #ident #ty_generics #maybe_where_clause
        {
        }

        #handle

    }
}

fn generate_handle(
    generics: &util::GenericsTokenStreams,
    notif_where: Option<&WhereClause>,
    ident: &proc_macro2::Ident,
    handle_type_name: &proc_macro2::Ident,
) -> proc_macro2::TokenStream {
    let util::GenericsTokenStreams {
        _generic_params: _,
        impl_generics,
        ty_generics,
        maybe_where_clause,
    } = generics;

    // be explicit. be very explicit.
    // FUTURE: builder pattern here
    let generated_handle = quote! {
        impl #impl_generics #ident #ty_generics #maybe_where_clause {
            pub async fn spawn( meta: <Self as ::trolley::Spawnable>::Meta,
                max_concurrent_readers: u32,
                event_channel_depth: usize,
                call_and_internal_event_queue_depth: usize,
                notif_queue_depth: usize,
                internal_loopback_queues_depth: Option<usize>,
            ) -> (#handle_type_name #ty_generics, ::trolley::events::Receiver<<#ident #ty_generics as ::trolley::Spawnable>::Event>) {
                let (raw_handle, event_rx) =
                    <Self as ::trolley::Router>::spawn_from_meta(meta,
                        max_concurrent_readers,
                        event_channel_depth,
                        call_and_internal_event_queue_depth,
                        notif_queue_depth,
                        internal_loopback_queues_depth).await;

                (#handle_type_name::from(raw_handle), event_rx)
            }
        }

        #[derive(Clone)]
        pub struct #handle_type_name #ty_generics #maybe_where_clause {
            inner: ::trolley::router::Handle<#ident #ty_generics>,
            dequeue_timeout: Option<::trolley::Duration>,
            state_timeout: Option<::trolley::Duration>,
            exec_timeout: Option<::trolley::Duration> }

        impl #impl_generics ::core::fmt::Debug for #handle_type_name #ty_generics #maybe_where_clause {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.debug_struct(stringify!(#handle_type_name))
                 .field("dequeue_timeout", &self.dequeue_timeout)
                 .field("state_timeout", &self.dequeue_timeout)
                 .field("exec_timeout", &self.exec_timeout)
                 .finish_non_exhaustive()
            }
        }

        impl #impl_generics From<::trolley::router::Handle<#ident #ty_generics>> for #handle_type_name #ty_generics #maybe_where_clause {
            fn from(value: ::trolley::router::Handle<#ident #ty_generics>) -> Self {
                Self{inner: value,
                    dequeue_timeout: None,
                    state_timeout: None,
                    exec_timeout: None}
            }
        }

        impl #impl_generics #handle_type_name #ty_generics #maybe_where_clause {
            pub async fn shutdown(self) -> <#ident #ty_generics as ::trolley::Spawnable>::ShutdownResult {
                self.inner.shutdown().await
            }
        }

        impl #impl_generics #handle_type_name #ty_generics #notif_where {
            pub async fn notify(&self, notif: <#ident #ty_generics as ::trolley::NotificationHandler>::Notif) ->
                ::core::result::Result<(), ::trolley::router::handle::NotifyError> {
                self.inner.notify(notif).await
            }

            pub fn try_notify(&self, notif: <#ident #ty_generics as ::trolley::NotificationHandler>::Notif) ->
                ::core::result::Result<(), ::trolley::router::handle::TryNotifyError<<#ident #ty_generics as ::trolley::NotificationHandler>::Notif>> {
                self.inner.try_notify(notif)
            }
        }
    };

    generated_handle
}
