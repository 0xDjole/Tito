use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::FutureExt;
use tokio::time::timeout;

use super::{QueueAck, QueueEvent, QueueHandlerResult};

pub(crate) const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_secs(10 * 60);

pub(crate) enum HandlerExecution {
    Finished(QueueHandlerResult),
    Panicked,
    TimedOut,
}

pub(crate) async fn execute_handler<T, H>(
    handler: &H,
    storage_key: &str,
    mut event: QueueEvent<T>,
    handler_timeout: Duration,
) -> HandlerExecution
where
    T: Send + 'static,
    H: Fn(QueueEvent<T>) -> BoxFuture<'static, QueueHandlerResult>,
{
    event.pending_key = Some(storage_key.to_string());
    let handler_future = match catch_unwind(AssertUnwindSafe(|| handler(event))) {
        Ok(handler_future) => handler_future,
        Err(_) => return HandlerExecution::Panicked,
    };

    match timeout(
        handler_timeout,
        AssertUnwindSafe(handler_future).catch_unwind(),
    )
    .await
    {
        Ok(Ok(result)) => HandlerExecution::Finished(result),
        Ok(Err(_)) => HandlerExecution::Panicked,
        Err(_) => HandlerExecution::TimedOut,
    }
}

pub(crate) fn handler_outcome<T>(
    execution: HandlerExecution,
    event: &QueueEvent<T>,
    handler_timeout: Duration,
) -> Option<QueueAck> {
    match execution {
        HandlerExecution::Finished(Ok(ack)) => Some(ack),
        HandlerExecution::Finished(Err(error)) => {
            log::error!(
                "Queue handler failed for event {} ({}); leaving it pending for redelivery: {}",
                event.id,
                event.key,
                error
            );
            None
        }
        HandlerExecution::Panicked => {
            log::error!(
                "Queue handler panicked for event {} ({}); leaving it pending for redelivery",
                event.id,
                event.key
            );
            None
        }
        HandlerExecution::TimedOut => {
            log::error!(
                "Queue handler timed out after {:?} for event {} ({}); leaving it pending for redelivery",
                handler_timeout,
                event.id,
                event.key
            );
            None
        }
    }
}
