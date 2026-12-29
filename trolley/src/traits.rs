//! The traits module describes the basic traits a router can implement to provide a given method as a service, with access to either `&self` or `&mut self`
//! FUTURE: improve docs

/// A const service, operating on `&self`
/// Multiple different const service calls can be executed concurrently
pub trait Service<Input>: Send + Sync + 'static
where
    Input: Send + 'static,
{
    /// The return type of the service
    type Output: Send;

    /// The function which executes the work of the service, yielding an `Output`
    fn call(&self, input: Input) -> impl Future<Output = Self::Output> + Send;
}

/// A mut service, operating on `&mut self`
/// Only one mut service call can be executed concurrently, so mut calls fence any and all const calls before and after themselves.
pub trait ServiceMut<Input>: Send + Sync + 'static
where
    Input: Send + 'static,
{
    /// The return type of the service
    type Output: Send;

    /// The function which executes the work of the service, yielding an `Output`
    fn call(&mut self, input: Input) -> impl Future<Output = Self::Output> + Send;
}
