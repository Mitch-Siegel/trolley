pub trait Service<Input>: Send + Sync + 'static
where
    Input: Send + 'static,
{
    type Output: Send;
    fn call(&self, input: Input) -> impl Future<Output = Self::Output> + Send;
}

pub trait ServiceMut<Input>: Send + Sync + 'static
where
    Input: Send + 'static,
{
    type Output: Send;
    fn call(&mut self, input: Input) -> impl Future<Output = Self::Output> + Send;
}
