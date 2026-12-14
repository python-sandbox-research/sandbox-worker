use serde::Deserialize;
use uuid::{Uuid, Variant, Version};

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum MessageExecutionId {
    Current(Uuid),
    Legacy(i64),
}

impl MessageExecutionId {
    pub fn resolve(&self, version: u8, message_id: &str, kind: &str) -> Option<Uuid> {
        match (self, version, kind) {
            (Self::Current(id), 2, "execution.run.v2")
                if id.get_variant() == Variant::RFC4122
                    && id.get_version() == Some(Version::Custom)
                    && id.to_string() == message_id =>
            {
                Some(*id)
            }
            // In-flight v1 deliveries must match the IDs assigned by both migrations.
            (Self::Legacy(id), 1, "execution.run.v1")
                if *id > 0 && id.to_string() == message_id =>
            {
                let hex = format!("{id:016x}");
                Uuid::parse_str(&format!("000000000000800{}8{}", &hex[..1], &hex[1..])).ok()
            }
            _ => None,
        }
    }
}
