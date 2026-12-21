use crate::error::Error;
use lapin::options::BasicPublishOptions;
use lapin::{BasicProperties, Channel, Confirmation};

pub async fn publish_confirmed(
    channel: &Channel,
    queue: &str,
    payload: &[u8],
    properties: BasicProperties,
    unconfirmed: &'static str,
) -> Result<(), Error> {
    let confirmation = channel
        .basic_publish(
            "".into(),
            queue.into(),
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            payload,
            properties,
        )
        .await?
        .await?;
    if !matches!(confirmation, Confirmation::Ack(None)) {
        return Err(unconfirmed.into());
    }
    Ok(())
}
