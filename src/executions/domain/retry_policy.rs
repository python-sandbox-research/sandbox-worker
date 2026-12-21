const RETRY_DELAYS: [i32; 4] = [2, 10, 30, 120];

pub fn exhausted(failures: i32) -> bool {
    failures as usize > RETRY_DELAYS.len()
}

pub fn retry_delay(failures: i32) -> i32 {
    RETRY_DELAYS.get(failures as usize).copied().unwrap_or(0)
}
