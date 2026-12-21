use sandbox_framework::code::source_code::SourceCode;
use serde_json::json;
use sha2::{Digest, Sha256};

pub fn fingerprint(code: &SourceCode) -> Vec<u8> {
    let payload = format!(
        "[{}, {}, {}]",
        json!(code.text),
        json!(code.language),
        json!(code.version)
    );
    Sha256::digest(payload).to_vec()
}
