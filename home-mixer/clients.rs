/// Client implementations for external services (placeholder)
pub mod dummy {
    pub struct DummyClient;
    
    impl DummyClient {
        pub async fn new() -> Self {
            DummyClient
        }
        
        pub async fn do_something(&self) -> Result<(), Box<dyn std::error::Error>> {
            Ok(())
        }
    }
}