/// Utility functions and traits for candidate pipeline
pub fn short_type_name(full_type_name: &str) -> &str {
    full_type_name
        .rsplit("::")
        .next()
        .unwrap_or(full_type_name)
}

pub trait DummyTrait {
    fn dummy(&self) -> String;
}

/// Default implementation
impl DummyTrait for String {
    fn dummy(&self) -> String {
        format!("dummy: {}", self)
    }
}
