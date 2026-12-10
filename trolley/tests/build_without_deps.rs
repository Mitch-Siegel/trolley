use trolley::router;

#[derive(Debug)]
#[allow(unused)]
struct ServiceProvider {}

#[derive(Debug)]
#[allow(unused)]
struct ServiceProviderMeta {}

impl trolley::RouterMeta for ServiceProviderMeta {
    type RouterState = ServiceProvider;
}

impl trolley::RouterBase for ServiceProvider {
    type Event = ();
    type Notif = ();
    type ShutdownResult = ();

    async fn shutdown(self) -> Self::ShutdownResult {
        unimplemented!()
    }

    fn handle_notification(&mut self, _notif: Self::Notif) {
        unimplemented!()
    }
}

impl trolley::RouterPriv for ServiceProvider {
    type InternalEvent = ();
    type Meta = ServiceProviderMeta;

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(_meta: Self::Meta, _ctx: router::Ctx<Self>) -> Self {
        Self {}
    }
}

impl trolley::Router for ServiceProvider {}

#[allow(unused)]
#[derive(Debug)]
struct DoStuff {}

impl trolley::Service<DoStuff> for ServiceProvider {
    type Output = ();
    async fn call(&self, _input: DoStuff) -> Self::Output {
        unimplemented!()
    }
}

impl trolley::ServiceMut<DoStuff> for ServiceProvider {
    type Output = ();
    async fn call(&mut self, _input: DoStuff) -> Self::Output {
        unimplemented!()
    }
}
