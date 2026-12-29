include!("./ui/common/compile_test_common.rs");

use trolley::{Service, ServiceMut};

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
async fn minimal_startup_shutdown_manual_router() {
    let (handle, _events) =
        ServiceProvider::spawn_from_params(ServiceProviderParams {}, 1, 1, 1, 1, None).await;

    handle.shutdown().await;
}
