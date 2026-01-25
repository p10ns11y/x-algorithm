// Mock implementation of xai_wily

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WilyConfig {
    pub service_name: String,
    pub environment: String,
    pub endpoint: Option<String>,
}

impl Default for WilyConfig {
    fn default() -> Self {
        Self::new("thunder", "dev")
    }
}

impl WilyConfig {
    pub fn new(service_name: &str, environment: &str) -> Self {
        Self {
            service_name: service_name.to_string(),
            environment: environment.to_string(),
            endpoint: None,
        }
    }
}
