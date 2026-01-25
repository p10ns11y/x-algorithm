use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::candidate_pipeline::query_features::UserFeatures;
use crate::clients::strato_client::StratoClient;
use std::sync::Arc;
use tonic::async_trait;
use xai_candidate_pipeline::query_hydrator::QueryHydrator;
use xai_strato::{StratoResult, StratoValue, decode};

pub struct UserFeaturesQueryHydrator {
    pub strato_client: Arc<dyn StratoClient + Send + Sync>,
}

#[async_trait]
impl QueryHydrator<ScoredPostsQuery> for UserFeaturesQueryHydrator {
    #[xai_stats_macro::receive_stats]
    async fn hydrate(&self, query: &ScoredPostsQuery) -> Result<ScoredPostsQuery, String> {
        let user_id = query.user_id;
        let client = &self.strato_client;
        let result = client.get_user_features(user_id);
        let result = result.await.map_err(|e| e.to_string())?;
        let decoded: StratoResult<StratoValue<UserFeatures>> = decode(&result);
        match decoded {
            StratoResult::Ok(v) => {
                let user_features = v.v.unwrap_or_default();
                Ok(ScoredPostsQuery {
                    user_features,
                    ..Default::default()
                })
            }
            StratoResult::Err(_) => Err("Error received from strato".to_string()),
        }
    }

    fn update(&self, query: &mut ScoredPostsQuery, hydrated: ScoredPostsQuery) {
        query.user_features = hydrated.user_features;
    }

    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use crate::candidate_pipeline::query::ScoredPostsQuery;
    use crate::candidate_pipeline::query_features::UserFeatures;
    use xai_strato::{StratoResult, StratoValue};
    use serde_json;

    // Mock StratoClient for testing
    struct MockStratoClient {
        response: Option<Result<String, String>>,
    }

    impl MockStratoClient {
        fn new(response: Option<Result<String, String>>) -> Self {
            Self { response }
        }
    }

    // Implement the trait assuming it's defined as
    #[async_trait]
    impl crate::clients::strato_client::StratoClient for MockStratoClient {
        async fn get_user_features(&self, _user_id: i64) -> Result<String, String> {
            self.response.clone().unwrap_or(Ok("{}".to_string()))
        }
    }

    #[tokio::test]
    async fn test_hydrate_success() {
        let user_features = UserFeatures {
            muted_keywords: vec!["test".to_string()],
            blocked_user_ids: vec![1, 2],
            muted_user_ids: vec![3, 4],
            followed_user_ids: vec![5, 6],
            subscribed_user_ids: vec![7, 8],
        };
        let strato_value = StratoValue { v: Some(user_features.clone()) };
        let strato_result = StratoResult::Ok(strato_value);
        let response = serde_json::to_string(&strato_result).unwrap();
        let mock_client = Arc::new(MockStratoClient::new(Some(Ok(response))));
        let hydrator = UserFeaturesQueryHydrator {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = hydrator.hydrate(&query).await;

        assert!(result.is_ok());
        let hydrated = result.unwrap();
        assert_eq!(hydrated.user_features, user_features);
    }

    #[tokio::test]
    async fn test_hydrate_client_error() {
        let mock_client = Arc::new(MockStratoClient::new(Some(Err("Client error".to_string()))));
        let hydrator = UserFeaturesQueryHydrator {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = hydrator.hydrate(&query).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "Client error");
    }

    #[tokio::test]
    async fn test_hydrate_decode_error() {
        let mock_client = Arc::new(MockStratoClient::new(Some(Ok("invalid json".to_string()))));
        let hydrator = UserFeaturesQueryHydrator {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = hydrator.hydrate(&query).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "Error received from strato");
    }

    #[tokio::test]
    async fn test_hydrate_empty_features() {
        let strato_value = StratoValue { v: None };
        let strato_result = StratoResult::Ok(strato_value);
        let response = serde_json::to_string(&strato_result).unwrap();
        let mock_client = Arc::new(MockStratoClient::new(Some(Ok(response))));
        let hydrator = UserFeaturesQueryHydrator {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = hydrator.hydrate(&query).await;

        assert!(result.is_ok());
        let hydrated = result.unwrap();
        assert_eq!(hydrated.user_features, UserFeatures::default());
    }

    #[test]
    fn test_update() {
        let mock_client = MockStratoClient::new(None);
        let hydrator = UserFeaturesQueryHydrator {
            strato_client: Arc::new(mock_client),
        };

        let mut query = ScoredPostsQuery {
            user_id: 123,
            user_features: UserFeatures::default(),
            ..Default::default()
        };

        let hydrated = ScoredPostsQuery {
            user_id: 123,
            user_features: UserFeatures {
                muted_keywords: vec!["updated".to_string()],
                ..Default::default()
            },
            ..Default::default()
        };

        hydrator.update(&mut query, hydrated);

        assert_eq!(query.user_features.muted_keywords, vec!["updated".to_string()]);
    }

    #[test]
    fn test_name() {
        let mock_client = Arc::new(MockStratoClient::new(None));
        let hydrator = UserFeaturesQueryHydrator {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        assert_eq!(hydrator.name(), "home_mixer::query_hydrators::user_features_query_hydrator::UserFeaturesQueryHydrator");
    }
}
