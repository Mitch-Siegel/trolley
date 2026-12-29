use trolley::{Router, Spawnable, router::RouterCtx};

#[derive(Router)]
struct ServiceProvider {}

struct ServiceProviderParams {}

impl Spawnable for ServiceProvider {
    type Params = ServiceProviderParams;
    type Event = ();
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        ctx.send_internal_event(()).unwrap();
        Self {}
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

fn main() {
}