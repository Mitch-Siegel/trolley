use trolley::{Router, Service, ServiceMut, Spawnable, router::RouterCtx};

#[derive(Router)]
struct ServiceProvider {}

struct ServiceProviderParams {}

impl Spawnable for ServiceProvider {
    type Params = ServiceProviderParams;
    type Event = ();
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_params: Self::Params, _ctx: RouterCtx<Self>) -> Self {
        Self {}
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

#[allow(unused)]
struct DoStuff {}

impl Service<DoStuff> for ServiceProvider {
    type Output = ();
    async fn call(&self, _input: DoStuff) -> Self::Output {
        unimplemented!()
    }
}

impl ServiceMut<DoStuff> for ServiceProvider {
    type Output = ();
    async fn call(&mut self, _input: DoStuff) -> Self::Output {
        unimplemented!()
    }
}

#[tokio::test]
async fn minimal_spawn_from_params_shutdown_derive_router() {
    let (handle, _events) =
        ServiceProvider::spawn_from_params(ServiceProviderParams {}, 1, 1, 1, 1, None).await;

    handle.shutdown().await;
}

#[tokio::test]
async fn minimal_spawn_shutdown_derive_router() {
    let (handle, _events) =
        ServiceProvider::spawn(ServiceProviderParams {}, 1, 1, 1, 1, None).await;

    handle.shutdown().await;
}
