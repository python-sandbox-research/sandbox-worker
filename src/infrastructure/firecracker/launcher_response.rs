use crate::infrastructure::firecracker::guest_output::GuestOutput;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum LauncherResponse {
    Completed(GuestOutput),
    Unavailable { error: String },
}
