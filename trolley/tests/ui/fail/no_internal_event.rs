use trolley::{Router, Spawnable, router::RouterCtx};

#[derive(Router)]
struct ServiceProvider {}

struct ServiceProviderMeta {}

impl Spawnable for ServiceProvider {
    type Event = ();
    type Meta = ServiceProviderMeta;
    type ShutdownResult = ();

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_meta: Self::Meta, ctx: RouterCtx<Self>) -> Self {
        ctx.send_internal_event(()).unwrap();
        Self {}
    }

    async fn shutdown(self) -> Self::ShutdownResult {}
}

fn main() {
}