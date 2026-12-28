use trolley::{Router, Service, ServiceMut, Spawnable, router::RouterCtx};

#[derive(Router)]
struct ServiceProvider {}

struct ServiceProviderMeta {}

impl Spawnable for ServiceProvider {
    type Event = ();
    type Meta = ServiceProviderMeta;
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_meta: Self::Meta, _ctx: RouterCtx<Self>) -> Self {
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
async fn minimal_spawn_from_meta_shutdown_derive_router() {
    let (handle, _events) =
        ServiceProvider::spawn_from_meta(ServiceProviderMeta {}, 1, 1, 1, 1, None).await;

    handle.shutdown().await;
}

#[tokio::test]
async fn minimal_spawn_shutdown_derive_router() {
    let (handle, _events) = ServiceProvider::spawn(ServiceProviderMeta {}, 1, 1, 1, 1, None).await;

    handle.shutdown().await;
}
