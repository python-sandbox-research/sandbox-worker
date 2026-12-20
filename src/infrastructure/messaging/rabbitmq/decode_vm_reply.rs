use crate::error::Error;
use crate::infrastructure::messaging::dto::vm_result::VmResult;
use lapin::message::Delivery;
use lapin::types::ShortString;
use sandbox_framework::execution::execution_result::ExecutionResult;
use uuid::Uuid;

pub fn decode_vm_reply(
    reply: Delivery,
    execution: Uuid,
    attempt: Uuid,
) -> Result<ExecutionResult, Error> {
    let properties = &reply.properties;
    if reply.data.len() > 1024 * 1024
        || properties.kind().as_ref().map(ShortString::as_str) != Some("execution.finished.v1")
        || properties.content_type().as_ref().map(ShortString::as_str) != Some("application/json")
        || properties.message_id().as_ref().map(ShortString::as_str)
            != Some(attempt.to_string().as_str())
    {
        return Err("Invalid VM reply envelope".into());
    }
    serde_json::from_slice::<VmResult>(&reply.data)?.into_result(execution, attempt)
}
