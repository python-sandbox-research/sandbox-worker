#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Analyze,
    Prepare,
    Execute,
    FileAccess,
    Validate,
    Apply,
}
