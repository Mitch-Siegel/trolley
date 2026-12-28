use trolley::{Router, Spawnable, router::{self, RouterCtx}, events};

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

impl Router for ServiceProvider {}

#[allow(unused)]
async fn make_service_provider() -> (router::Handle<ServiceProvider>, events::Receiver<<ServiceProvider as Spawnable>::Event>) {
    ServiceProvider::spawn_from_meta(ServiceProviderMeta{}, 1, 1, 1, 1, None).await
}