//! Track the next execution or approval deadline for a single native turn.
use crate::core::error::Error;
use std::time::Duration;
use tokio::{
    sync::watch,
    time::{sleep_until, Instant},
};

const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const APPROVAL_TIMEOUT: Duration = Duration::from_secs(300);
const IDLE_CODE: &str = "AGY_TURN_IDLE_TIMEOUT";
const APPROVAL_CODE: &str = "AGY_APPROVAL_TIMEOUT";

#[derive(Clone)]
pub(super) struct TurnActivity(watch::Sender<(Instant, &'static str)>);

impl TurnActivity {
    pub(super) fn new() -> Self {
        Self(watch::channel((Instant::now() + IDLE_TIMEOUT, IDLE_CODE)).0)
    }

    pub(super) fn progress(&self) {
        self.0
            .send_replace((Instant::now() + IDLE_TIMEOUT, IDLE_CODE));
    }

    pub(super) fn awaiting_approval(&self) {
        self.0
            .send_replace((Instant::now() + APPROVAL_TIMEOUT, APPROVAL_CODE));
    }

    pub(super) async fn expired(&self) -> Error {
        let mut changes = self.0.subscribe();
        loop {
            let (deadline, code) = *changes.borrow_and_update();
            tokio::select! {
                biased;
                _ = changes.changed() => (),
                _ = sleep_until(deadline) => return Error::new(Error::timed_out().status, code),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn activity_keeps_a_long_turn_alive_until_it_goes_idle() {
        let activity = TurnActivity::new();
        let started = Instant::now();
        tokio::join!(
            async {
                for _ in 0..3 {
                    tokio::time::sleep(Duration::from_secs(240)).await;
                    activity.progress();
                }
            },
            async {
                assert_eq!(activity.expired().await.code, IDLE_CODE);
                assert_eq!(started.elapsed(), Duration::from_secs(1020));
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn approval_has_its_own_deadline_and_reply_restarts_execution_timing() {
        let activity = TurnActivity::new();
        let started = Instant::now();
        tokio::join!(
            async {
                tokio::time::sleep(Duration::from_secs(270)).await;
                activity.awaiting_approval();
                tokio::time::sleep(Duration::from_secs(270)).await;
                activity.progress();
                tokio::time::sleep(Duration::from_secs(270)).await;
                activity.awaiting_approval();
            },
            async {
                assert_eq!(activity.expired().await.code, APPROVAL_CODE);
                assert_eq!(started.elapsed(), Duration::from_secs(1110));
            }
        );
    }
}
