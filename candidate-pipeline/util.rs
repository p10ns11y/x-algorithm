pub fn short_type_name(full: &str) -> &str {
    full.split("::").last().unwrap_or(full)
}