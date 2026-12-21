use crate::error::Error;
use crate::infrastructure::messaging::dto::message_execution_id::MessageExecutionId;
use lapin::message::Delivery;
use sandbox_framework::code::source_code::SourceCode;
use sandbox_framework::execution::execution_job::ExecutionJob;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunExecution {
    schema_version: u8,
    message_id: String,
    execution_id: MessageExecutionId,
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
        let id = message
            .execution_id
            .resolve(
                message.schema_version,
                &message.message_id,
                properties
                    .kind()
                    .as_ref()
                    .map(|value| value.as_str())
                    .unwrap_or_default(),
            )
            .ok_or("invalid execution ID or message version")?;
        if message.step_number <= 0
            || message.session_id.is_empty()
            || message.session_id.len() > 128
            || !message
                .session_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            || message.code.len() > 64 * 1024
            || message.code.contains('\0')
            || message.code.trim().is_empty()
            || [&message.language, &message.version].iter().any(|value| {
                !value.starts_with(|c: char| c.is_ascii_alphanumeric())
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
        {
            return Err(std::io::Error::other("invalid execution command or AMQP metadata").into());
        }
        Ok(ExecutionJob {
            id,
            session_id: message.session_id,
            step_number: message.step_number,
            code: SourceCode {
                text: message.code,
                language: message.language,
                version: message.version,
            },
        })
    }
}
