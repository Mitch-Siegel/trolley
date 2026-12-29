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

            /// Spawn a runtime associated with handling service calls and sending events
            /// (handling notifications and internal events if appplicable too)
            /// This runtime runs indefinitely until shut down manually by calling `Handle<Self>::shutdown()`
            ///
            /// * `params` - Arguments passed directly to [::trolley::Spawnable::new] to construct the backing state object
            /// * `max_concurrent_readers` - (up to) How many Const operations can be handled at once
            /// * `event_channel_depth` - Depth of the queue for events sent from the Router to the event Receiver
            /// * `call_queue_depth` - How many calls can be queued at once, from [`Handle::call()`]
            /// * `priority_queue_depth` - How many notifications can be queued at once, from [`Handle::notify()`]
            /// * `internal_loopback_queue_depth` - How many additional internally-retransmitted notifications/internal events (if applicable) may be sent from within the router's handler functions, to itself
            ///     This limit is additive on top of `priority_queue_depth`, which is used by the outside world when notifying the Router. `None` means unlimited. This additional limit holds for the entire
            ///     lifetime of the router, including any sends conducted from within [::trolley::Spawnable::new]
            ///
            /// # Panics
            /// - If `event_channel_depth` is 0
            /// - If called outside a tokio runtime
            /// - If [::trolley::Spawnable::new] panics
            /// - If any of `max_concurrent_readers`, `event_channel_depth`, `call_queue_depth`, or `priority_queue_depth` == 0
            pub async fn spawn( params: <Self as ::trolley::Spawnable>::Params,
                max_concurrent_readers: u32,
                event_channel_depth: usize,
                call_queue_depth: usize,
                priority_queue_depth: usize,
                internal_loopback_queues_depth: Option<usize>,
            ) -> (#handle_type_name #ty_generics, ::trolley::events::Receiver<<#ident #ty_generics as ::trolley::Spawnable>::Event>) {
                let (raw_handle, event_rx) =
                    <Self as ::trolley::Router>::spawn_from_params(params,
                        max_concurrent_readers,
                        event_channel_depth,
                        call_queue_depth,
                        priority_queue_depth,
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
                 .field("state_timeout", &self.state_timeout)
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
            /// Shut down the running router, waiting for all in-flight operations to dequeue, acquire state, and finish executing (or time out)
            ///
            /// # Panics
            /// If `State`'s implementation of [`::trolley::Spawnable::shutdown()`] panics
            /// If the router was already shut down from elsewhere
            pub async fn shutdown(self) -> <#ident #ty_generics as ::trolley::Spawnable>::ShutdownResult {
                self.inner.shutdown().await
            }
        }

        impl #impl_generics #handle_type_name #ty_generics #notif_where {
            /// Send a notification to the router, waiting for capacity if it's not available
            ///
            /// # Errors
            /// [`::trolley::router::handle::NotifyError::RouterShutdown`] - when Router has been shut down
            pub async fn notify(&self, notif: <#ident #ty_generics as ::trolley::NotificationHandler>::Notif) ->
            ::core::result::Result<(), ::trolley::router::handle::NotifyError<<#ident #ty_generics as ::trolley::NotificationHandler>::Notif>> {
                self.inner.notify(notif).await
            }

            /// Send a notification to the router, returning immediately if no capacity is available
            ///
            /// # Errors
            /// [`::trolley::router::handle::TryNotifyError::Full`] - when the internal queue is at capacity
            /// [`::trolley::router::handle::TryNotifyError::RouterShutdown`] - when Router has been shut down
            pub fn try_notify(&self, notif: <#ident #ty_generics as ::trolley::NotificationHandler>::Notif) ->
                ::core::result::Result<(), ::trolley::router::handle::TryNotifyError<<#ident #ty_generics as ::trolley::NotificationHandler>::Notif>> {
                self.inner.try_notify(notif)
            }
        }
    };

    generated_handle
}
