use std::fmt;

use tokio::time::Duration;

use crate::{
    Router, Service, ServiceMut,
    router::{self, CallError},
};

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
