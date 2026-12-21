use crate::error::Error;
use crate::executions::infrastructure::messaging::dto::vm_result::VmResult;
use lapin::message::Delivery;
use lapin::types::ShortString;
use uuid::Uuid;

pub fn decode_vm_reply(reply: &Delivery) -> Result<Uuid, Error> {
    let properties = &reply.properties;
    let execution = Uuid::parse_str(
        properties
            .message_id()
            .as_ref()
            .ok_or("Missing VM reply ID")?
            .as_str(),
    )?;
    if execution.is_nil()
        || reply.data.len() > 1024 * 1024
        || properties.kind().as_ref().map(ShortString::as_str) != Some("execution.finished.v1")
        || properties.content_type().as_ref().map(ShortString::as_str) != Some("application/json")
        || properties.message_id().as_ref().map(ShortString::as_str)
            != Some(execution.to_string().as_str())
    {
        return Err("Invalid VM reply envelope".into());
    }
    serde_json::from_slice::<VmResult>(&reply.data)?.into_result(execution, execution)?;
    Ok(execution)
}
