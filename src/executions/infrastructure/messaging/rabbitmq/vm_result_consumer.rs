use super::declare_queue::declare_queue;
use super::decode_vm_reply::decode_vm_reply;
use crate::error::Error;
use crate::executions::infrastructure::db::repository::vm_result_repository::VmResultRepository;
use crate::shutdown::Shutdown;
use futures_util::TryStreamExt;
use lapin::{Connection, Consumer, message::Delivery, options::BasicRejectOptions};
use std::time::Duration;
use tokio::time::timeout;

pub struct VmResultConsumer {
    _connection: Connection,
    consumer: Consumer,
}

pub async fn connect_vm_results(url: &str, queue: &str) -> Result<VmResultConsumer, Error> {
    timeout(Duration::from_secs(10), async {
        let connection = Connection::connect(url, Default::default()).await?;
        let channel = connection.create_channel().await?;
        declare_queue(&channel, queue).await?;
        channel.basic_qos(1, Default::default()).await?;
        let consumer = channel
            .basic_consume(
                queue.into(),
                "".into(),
                Default::default(),
                Default::default(),
            )
            .await?;
        Ok::<_, Error>(VmResultConsumer {
            _connection: connection,
            consumer,
        })
    })
    .await?
}

impl VmResultConsumer {
    pub async fn next(&mut self) -> Result<Delivery, Error> {
        self.consumer
            .try_next()
            .await?
            .ok_or_else(|| "VM result consumer cancelled".into())
    }

    pub async fn run(
        mut self,
        results: &VmResultRepository,
        stop: &mut Shutdown,
    ) -> Result<(), Error> {
        loop {
            let delivery = tokio::select! {
                biased;
                _ = stop.wait() => return Ok(()),
                next = self.next() => next?,
            };
            receive(results, delivery).await?;
        }
    }
}

pub async fn receive(results: &VmResultRepository, delivery: Delivery) -> Result<(), Error> {
    if let Ok(id) = decode_vm_reply(&delivery)
        && results.receive(id, &delivery.data).await?
    {
        delivery.ack(Default::default()).await?;
    } else {
        delivery
            .reject(BasicRejectOptions { requeue: false })
            .await?;
    }
    Ok(())
}
