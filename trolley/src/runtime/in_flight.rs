use tokio::sync::watch;

pub(in crate::runtime) struct InFlight(watch::Sender<usize>);

impl InFlight {
    pub(in crate::runtime) fn new() -> Self {
        Self(watch::Sender::new(0))
    }

    pub(in crate::runtime) fn start(&self) -> InFlightToken {
        self.0.send_modify(|n| *n += 1);
        InFlightToken(self.0.clone())
    }

    pub(in crate::runtime) async fn wait_idle(&self) {
        self.0
            .subscribe()
            .wait_for(|n| *n == 0)
            .await
            .expect("self holds sender, channel can't close");
    }
}

#[must_use]
pub(in crate::runtime) struct InFlightToken(watch::Sender<usize>);

impl Drop for InFlightToken {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

#[cfg(test)]
mod tests {
    use super::InFlight;

    use std::time::Duration;

    use tokio::{sync::oneshot, time::timeout};

    #[tokio::test]
    async fn panicking_decrements_count() {
        let in_flight = InFlight::new();

        let (go, wait) = oneshot::channel::<()>();

        let token = in_flight.start();
        let run = tokio::spawn(async move {
            let _token = token;
            wait.await.unwrap();
            panic!("run panicked!");
        });

        assert!(
            timeout(Duration::from_millis(10), in_flight.wait_idle())
                .await
                .is_err()
        );

        go.send(()).unwrap();

        timeout(Duration::from_millis(10), in_flight.wait_idle())
            .await
            .expect("panicking should decrement count");

        assert!(run.await.unwrap_err().is_panic());
    }
}
