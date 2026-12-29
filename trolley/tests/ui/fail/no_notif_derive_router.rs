use trolley::{Router, Spawnable, router::RouterCtx};

#[derive(Router)]
struct ServiceProvider {}

struct ServiceProviderParams {}

impl Spawnable for ServiceProvider {
    type Event = ();
    type Params = ServiceProviderParams;
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        ctx.notify(()).unwrap();
        Self {}
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

#[tokio::main]
async fn main() {
    let (handle, _event_rx) = ServiceProvider::spawn(ServiceProviderParams{}, 1, 1, 1, 1, None).await;

    handle.notify(()).await.unwrap();
    handle.try_notify(()).unwrap();
}