/// Utility functions for request handling (placeholder)
pub fn generate_request_id() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("req-{}-{}", timestamp, rand::random::<u32>())
}