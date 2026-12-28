use trolley::{Router, Spawnable, router::RouterCtx};

struct ServiceProvider {}

struct ServiceProviderMeta {}

impl Spawnable for ServiceProvider {
    type Event = ();
    type Meta = ServiceProviderMeta;
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_meta: Self::Meta, ctx: RouterCtx<Self>) -> Self {
        ctx.notify(()).unwrap();
        Self {}
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

impl Router for ServiceProvider {}

#[tokio::main]
async fn main() {
    let (handle, _event_rx) =
        ServiceProvider::spawn_from_meta(ServiceProviderMeta {}, 1, 1, 1, 1, None).await;

    handle.notify(()).await.unwrap();
    handle.try_notify(()).unwrap();
}
