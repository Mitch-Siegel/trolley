use std::{marker, pin::Pin};

use tokio::sync::oneshot;
use tracing::Instrument;

#[cfg(feature = "route_spans")]
use tracing::Span;

use crate::runtime::notifying_rw_lock::{NotifyingRwLockReadGuard, NotifyingRwLockWriteGuard};
use crate::{Service, ServiceMut};

use crate::{
    router::{CallError, error},
    runtime::routed::{ConstRunnable, MutRunnable},
};

struct CallInnerResponder<Output>(Option<oneshot::Sender<Result<Output, CallError>>>);

impl<Output> CallInnerResponder<Output> {
    fn respond(mut self, rsp: Result<Output, CallError>) {
        if self.0.take().unwrap().send(rsp).is_err() {
            tracing::warn!("unable to write response");
        }
    }
}

impl<Output> Drop for CallInnerResponder<Output> {
    fn drop(&mut self) {
        // if no response has been issued, assume that we timed out in execute
        if let Some(rsp_tx) = self.0.take() {
            // don't care about errors, just make sure that if someone was waiting for us they know we dropped
            let _ = rsp_tx.send(Err(CallError::Timeout(error::Timeout::Execute)));
        }
    }
}

struct CallInner<Input, Output> {
    pub input: Input,
    pub responder: CallInnerResponder<Output>,
    #[cfg(feature = "route_spans")]
    pub parent_span: tracing::Span,
}

impl<Input, Output> CallInner<Input, Output> {
    #[allow(clippy::missing_const_for_fn)]
    fn new(input: Input, rsp_tx: oneshot::Sender<Result<Output, CallError>>) -> Self {
        Self {
            input,
            responder: CallInnerResponder(Some(rsp_tx)),
            #[cfg(feature = "route_spans")]
            parent_span: Span::current(),
        }
    }
}

pub(crate) struct ServiceCall<State, Input>
where
    Input: Send + 'static,
    State: Service<Input>,
{
    inner: CallInner<Input, <State as Service<Input>>::Output>,
    _state: marker::PhantomData<State>,
}

pub(crate) type RoutedCallResult<State, Input> =
    Result<<State as Service<Input>>::Output, CallError>;
pub(crate) type RoutedMutCallResult<State, Input> =
    Result<<State as ServiceMut<Input>>::Output, CallError>;

impl<State, Input> ServiceCall<State, Input>
where
    Input: Send + 'static,
    State: Service<Input>,
{
    pub(crate) fn new(input: Input) -> (Self, oneshot::Receiver<RoutedCallResult<State, Input>>) {
        let (rsp_tx, rsp_rx) = oneshot::channel();
        let routed = Self {
            inner: CallInner::new(input, rsp_tx),
            _state: marker::PhantomData,
        };
        (routed, rsp_rx)
    }
}

impl<State, Input> ConstRunnable<State> for ServiceCall<State, Input>
where
    Input: Send + 'static,
    State: Service<Input>,
{
    fn run(
        self: Box<Self>,
        state: NotifyingRwLockReadGuard<State>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            let span = self.span();
            let result = state.call(self.inner.input).instrument(span).await;

            self.inner.responder.respond(Ok(result));
        })
    }

    fn on_error(self: Box<Self>, error: CallError) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            self.inner.responder.respond(Err(error));
        })
    }

    fn span(&self) -> tracing::Span {
        #[cfg(feature = "route_spans")]
        return self.inner.parent_span.clone();
        #[cfg(not(feature = "route_spans"))]
        return tracing::Span::current();
    }
}

pub(crate) struct ServiceCallMut<State, Input>
where
    Input: Send + 'static,
    State: ServiceMut<Input>,
{
    inner: CallInner<Input, <State as ServiceMut<Input>>::Output>,
    _state: marker::PhantomData<State>,
}

impl<State, Input> ServiceCallMut<State, Input>
where
    Input: Send + 'static,
    State: ServiceMut<Input>,
{
    pub(crate) fn new(
        input: Input,
    ) -> (Self, oneshot::Receiver<RoutedMutCallResult<State, Input>>) {
        let (rsp_tx, rsp_rx) = oneshot::channel();
        let routed = Self {
            inner: CallInner::new(input, rsp_tx),
            _state: marker::PhantomData,
        };
        (routed, rsp_rx)
    }
}

impl<State, Input> MutRunnable<State> for ServiceCallMut<State, Input>
where
    Input: Send + 'static,
    State: ServiceMut<Input>,
{
    fn run(
        self: Box<Self>,
        mut state: NotifyingRwLockWriteGuard<State>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            let span = self.span();
            let result = state.call(self.inner.input).instrument(span).await;

            self.inner.responder.respond(Ok(result));
        })
    }

    fn on_error(self: Box<Self>, error: CallError) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            self.inner.responder.respond(Err(error));
        })
    }

    fn span(&self) -> tracing::Span {
        #[cfg(feature = "route_spans")]
        return self.inner.parent_span.clone();
        #[cfg(not(feature = "route_spans"))]
        return tracing::Span::current();
    }
}
