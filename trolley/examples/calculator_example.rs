//! A minimal example of a type implementing a few different service calls
//! FUTURE: improve docs

use trolley::{NotificationHandler, Router, Spawnable, router::RouterCtx};

use std::sync::Arc;
use tokio::{
    sync::RwLock,
    task::JoinSet,
    time::{Duration, sleep},
};

#[derive(Debug)]
pub enum AdditionError {
    BatteryDepleted,
    BatteryMissing,
}

#[trolley::interface]
impl Calculator {
    pub async fn add(&self, a: u32, b: u32) -> Result<u32, AdditionError> {
        {
            let mut maybe_battery = self.battery.write().await;
            if let Some(battery) = &mut *maybe_battery {
                if battery.charge == 0 {
                    return Err(AdditionError::BatteryDepleted);
                }
                battery.charge -= 1;
            } else {
                return Err(AdditionError::BatteryMissing);
            }
        }

        println!("starting addition");
        sleep(Duration::from_millis(500)).await;
        let result = a + b;
        println!("{a}+{b}={result}");
        Ok(result)
    }
}

#[derive(Debug)]
pub struct Battery {
    charge: u8,
}

#[derive(Debug)]
pub struct CalculatorParams {
    starting_charge: Option<u8>,
}

#[derive(Router)]
pub struct Calculator {
    _ctx: RouterCtx<Self>,
    battery: Arc<RwLock<Option<Battery>>>,
}

#[derive(Debug)]
pub enum CalculatorNotif {
    BatteryRemoved,
}

impl Spawnable for Calculator {
    type Params = CalculatorParams;
    type Event = ();
    type ShutdownResult = Option<Battery>;

    #[expect(clippy::unused_async_trait_impl)]
    async fn new(params: Self::Params, ctx: RouterCtx<Self>) -> Self {
        Self {
            _ctx: ctx,
            battery: Arc::new(RwLock::new(
                params.starting_charge.map(|charge| Battery { charge }),
            )),
        }
    }

    #[expect(clippy::unused_async_trait_impl)]
    async fn shutdown(self) -> Self::ShutdownResult {
        Arc::into_inner(self.battery).unwrap().into_inner()
    }
}

impl NotificationHandler for Calculator {
    type Notif = CalculatorNotif;

    fn handle_notification(&mut self, notif: Self::Notif) {
        match notif {
            CalculatorNotif::BatteryRemoved => {
                self.battery.try_write().unwrap().take();
            }
        }
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    println!("Hello, world!");

    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();

    let (handle, _events) = Calculator::spawn(
        CalculatorParams {
            starting_charge: Some(4),
        },
        3,
        4,
        4,
        4,
        Some(4),
    )
    .await;

    let mut really_hard_tasks = JoinSet::new();

    for to_add in 0..10 {
        tracing::debug!("spawn task {}", to_add);
        let my_handle = handle.clone();
        really_hard_tasks.spawn(async move { my_handle.add(123, to_add).await });
    }
    tracing::info!("done spawning tasks");

    sleep(Duration::from_secs(1)).await;
    handle
        .notify(CalculatorNotif::BatteryRemoved)
        .await
        .unwrap();

    while let Some(res) = really_hard_tasks.join_next().await {
        tracing::info!("{:?}", res);
    }

    // should return `None` since battery was removed
    assert!(handle.shutdown().await.is_none());
}
