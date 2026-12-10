use std::fmt;

pub trait Service<Input>: fmt::Debug
where
    Input: fmt::Debug,
{
    type Output: fmt::Debug;
    fn call(&self, input: Input) -> impl Future<Output = Self::Output> + Send;
}

pub trait ServiceMut<Input>: fmt::Debug
where
    Input: fmt::Debug,
{
    type Output: fmt::Debug;
    fn call(&mut self, input: Input) -> impl Future<Output = Self::Output> + Send;
}
