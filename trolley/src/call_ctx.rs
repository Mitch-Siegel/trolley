//! The call context implements a builder pattern so that callers may construct different types of calls.
//! FUTURE: improve docs

use std::fmt;

use tokio::time::Duration;

use crate::{
    Router, Service, ServiceMut,
    router::{self, CallError},
};

/// Describes a builder for calling a service
/// FUTURE: improve docs
#[derive(Debug, Copy, Clone)]
pub struct CallCtx<'a, State>
where
    State: Router,
{
    handle: &'a router::Handle<State>,
    // timeout: routed::Timeout,
}

impl<State> CallCtx<'_, State>
where
    State: Router,
{
    /// Call the service implemented by the router over `Input`
    pub async fn call<Input>(
        &self,
        input: Input,
        queue_timeout: Option<Duration>,
        state_timeout: Option<Duration>,
        execute_timeout: Option<Duration>,
    ) -> Result<<State as Service<Input>>::Output, CallError>
    where
        State: Service<Input>,
        Input: fmt::Debug + Send + 'static,
        <State as Service<Input>>::Output: Send,
    {
        self.handle
            .call(input, queue_timeout, state_timeout, execute_timeout)
            .await
    }

    /// Call the mut service implemented by the router over `Input`
    pub async fn call_mut<Input>(
        &self,
        input: Input,
        queue_timeout: Option<Duration>,
        state_timeout: Option<Duration>,
        execute_timeout: Option<Duration>,
    ) -> Result<<State as ServiceMut<Input>>::Output, CallError>
    where
        State: ServiceMut<Input>,
        Input: fmt::Debug + Send + 'static,
        <State as ServiceMut<Input>>::Output: Send,
    {
        self.handle
            .call_mut(input, queue_timeout, state_timeout, execute_timeout)
            .await
    }
}
