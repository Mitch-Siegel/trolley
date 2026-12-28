use std::{marker, pin::Pin};

#[cfg(feature = "route_spans")]
use tracing::Span;

use crate::{
    NotificationHandler,
    router::CallError,
    runtime::{notifying_rw_lock::NotifyingRwLockWriteGuard, routed::MutRunnable},
};

pub(crate) struct Notification<State>
where
    State: NotificationHandler,
{
    notif: State::Notif,
    #[cfg(feature = "route_spans")]
    parent_span: Span,
    _state: marker::PhantomData<State>,
}

impl<State> Notification<State>
where
    State: NotificationHandler,
{
    #[cfg(not(feature = "route_spans"))]
    pub(crate) const fn new(notif: State::Notif) -> Self {
        Self {
            notif,
            _state: marker::PhantomData::<State>,
        }
    }

    #[cfg(feature = "route_spans")]
    pub(crate) fn new(notif: State::Notif) -> Self {
        Self {
            notif,
            #[cfg(feature = "route_spans")]
            parent_span: Span::current(),
            _state: marker::PhantomData::<State>,
        }
    }
}

impl<State> MutRunnable<State> for Notification<State>
where
    State: NotificationHandler,
{
    fn run(
        self: Box<Self>,
        mut state: NotifyingRwLockWriteGuard<State>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            state.handle_notification(self.notif);
        })
    }

    fn on_error(self: Box<Self>, error: CallError) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        tracing::error!("{}", error);
        Box::pin(async move {})
    }

    fn span(&self) -> tracing::Span {
        #[cfg(feature = "route_spans")]
        return self.parent_span.clone();
        #[cfg(not(feature = "route_spans"))]
        return tracing::Span::current();
    }
}
