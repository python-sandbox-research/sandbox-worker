use crate::error::Error;
use lapin::message::Delivery;
use sandbox_framework::execution::execution_job::ExecutionJob;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunExecution {
    schema_version: u8,
    message_id: String,
    execution_id: i64,
    session_id: String,
    step_number: i64,
    code: String,
    language: String,
    version: String,
}

impl RunExecution {
    pub fn decode(delivery: &Delivery) -> Result<ExecutionJob, Error> {
        if delivery.data.len() > 128 * 1024 {
            return Err(std::io::Error::other("execution message exceeds 128 KiB").into());
        }
        let message: Self = serde_json::from_slice(&delivery.data)?;
        let properties = &delivery.properties;
        if message.schema_version != 1
            || message.execution_id <= 0
            || message.step_number <= 0
            || message.message_id != message.execution_id.to_string()
            || message.session_id.is_empty()
            || message.session_id.len() > 128
            || !message
                .session_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            || message.code.trim().is_empty()
            || [&message.language, &message.version].iter().any(|value| {
                value.is_empty()
                    || value.len() > 64
                    || !value
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"._+-".contains(&c))
            })
            || properties.message_id().as_ref().map(|value| value.as_str())
                != Some(message.message_id.as_str())
            || properties
                .correlation_id()
                .as_ref()
                .map(|value| value.as_str())
                != Some(message.session_id.as_str())
            || properties
                .content_type()
                .as_ref()
                .map(|value| value.as_str())
                != Some("application/json")
            || properties.kind().as_ref().map(|value| value.as_str()) != Some("execution.run.v1")
        {
            return Err(std::io::Error::other("invalid execution command or AMQP metadata").into());
        }
        Ok(ExecutionJob {
            id: message.execution_id,
            session_id: message.session_id,
            step_number: message.step_number,
            code: message.code,
            language: message.language,
            version: message.version,
        })
    }
}
