use std::{marker, pin::Pin};

#[cfg(feature = "route_spans")]
use tracing::Span;

use crate::{
    InternalEventHandler,
    router::CallError,
    runtime::{notifying_rw_lock::NotifyingRwLockReadGuard, routed::ConstRunnable},
};

pub(crate) struct InternalEvent<State>
where
    State: InternalEventHandler,
{
    inner: State::InternalEvent,
    #[cfg(feature = "route_spans")]
    parent_span: Span,
    _state: marker::PhantomData<State>,
}

impl<State> InternalEvent<State>
where
    State: InternalEventHandler,
{
    #[cfg(not(feature = "route_spans"))]
    pub(crate) const fn new(inner: State::InternalEvent) -> Self {
        Self {
            inner,
            _state: marker::PhantomData::<State>,
        }
    }

    #[cfg(feature = "route_spans")]
    pub(crate) fn new(inner: State::InternalEvent) -> Self {
        Self {
            inner,
            parent_span: Span::current(),
            _state: marker::PhantomData::<State>,
        }
    }
}

impl<State> ConstRunnable<State> for InternalEvent<State>
where
    State: InternalEventHandler,
{
    fn run(
        self: Box<Self>,
        state: NotifyingRwLockReadGuard<State>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            state.handle_internal_event(self.inner);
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
