// Stub clients module for open source release
// Re-exporting mock clients

pub use gizmoduck_client;
pub use phoenix_prediction_client;
pub use phoenix_retrieval_client;
pub use strato_client;
pub use tes_client as tweet_entity_service_client;
pub use thunder_client;
pub use uas_fetcher;

// Stub modules for missing clients
pub mod s2s {
    pub const S2S_CHAIN_PATH: &str = "/dev/null";
    pub const S2S_CRT_PATH: &str = "/dev/null";
    pub const S2S_KEY_PATH: &str = "/dev/null";
}

pub mod socialgraph_client {
    use async_trait::async_trait;

    #[derive(Clone, Debug, Default)]
    pub struct SocialGraphClient;

    impl SocialGraphClient {
        pub fn new() -> Self {
            SocialGraphClient
        }
    }

    #[async_trait]
    pub trait SocialGraphClientTrait: Send + Sync {
        async fn get_following(&self, user_id: i64) -> Result<Vec<i64>, String>;
    }

    #[async_trait]
    impl SocialGraphClientTrait for SocialGraphClient {
        async fn get_following(&self, _user_id: i64) -> Result<Vec<i64>, String> {
            // Stub implementation - return empty list
            Ok(vec![])
        }
    }
}
