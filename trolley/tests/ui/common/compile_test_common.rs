use trolley::{Router, Spawnable, router::{self, RouterCtx}, events};

struct ServiceProvider {}

struct ServiceProviderParams {}

impl Spawnable for ServiceProvider {
    type Params = ServiceProviderParams;
    type ShutdownResult = ();
    type Event = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_params: Self::Params, _ctx: RouterCtx<Self>) -> Self {
        Self {}
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

impl Router for ServiceProvider {}

#[allow(unused)]
async fn make_service_provider() -> (router::Handle<ServiceProvider>, events::Receiver<<ServiceProvider as Spawnable>::Event>) {
    ServiceProvider::spawn_from_params(ServiceProviderParams{}, 1, 1, 1, 1, None).await
}