use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::clients::strato_client::StratoClient;
use std::env;
use std::sync::Arc;
use tonic::async_trait;
use xai_candidate_pipeline::side_effect::{SideEffect, SideEffectInput};
use xai_strato::{StratoResult, StratoValue, decode};

pub struct CacheRequestInfoSideEffect {
    pub strato_client: Arc<dyn StratoClient + Send + Sync>,
}

#[async_trait]
impl SideEffect<ScoredPostsQuery, PostCandidate> for CacheRequestInfoSideEffect {
    fn enable(&self, query: Arc<ScoredPostsQuery>) -> bool {
        env::var("APP_ENV").unwrap_or_default() == "prod" && !query.in_network_only
    }

    async fn run(
        &self,
        input: Arc<SideEffectInput<ScoredPostsQuery, PostCandidate>>,
    ) -> Result<(), String> {
        let user_id: i64 = input.query.user_id;

        let post_ids: Vec<i64> = input
            .selected_candidates
            .iter()
            .map(|c| c.tweet_id)
            .collect();
        let client = &self.strato_client;
        let res = client
            .store_request_info(user_id, post_ids)
            .await
            .map_err(|e| e.to_string())?;
        let decoded: StratoResult<StratoValue<()>> = decode(&res);
        match decoded {
            StratoResult::Ok(_) => Ok(()),
            StratoResult::Err(_) => Err("error received from strato".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::env;
    use tonic::async_trait;
    use crate::candidate_pipeline::candidate::PostCandidate;
    use crate::candidate_pipeline::query::ScoredPostsQuery;
    use xai_candidate_pipeline::side_effect::SideEffectInput;
    use xai_strato::{StratoResult, StratoValue};
    use serde_json;

    // Mock StratoClient
    struct MockStratoClient {
        response: Option<Result<String, String>>,
    }

    impl MockStratoClient {
        fn new(response: Option<Result<String, String>>) -> Self {
            Self { response }
        }
    }

    #[async_trait]
    impl crate::clients::strato_client::StratoClient for MockStratoClient {
        async fn get_user_features(&self, _user_id: i64) -> Result<String, String> {
            unimplemented!()
        }

        async fn store_request_info(&self, _user_id: i64, _post_ids: Vec<i64>) -> Result<String, String> {
            self.response.clone().unwrap_or(Ok("{}".to_string()))
        }
    }

    #[test]
    fn test_enable_prod_not_in_network() {
        env::set_var("APP_ENV", "prod");
        let mock_client = Arc::new(MockStratoClient::new(None));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = Arc::new(ScoredPostsQuery {
            in_network_only: false,
            ..Default::default()
        });

        assert!(side_effect.enable(query));
    }

    #[test]
    fn test_enable_prod_in_network() {
        env::set_var("APP_ENV", "prod");
        let mock_client = Arc::new(MockStratoClient::new(None));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = Arc::new(ScoredPostsQuery {
            in_network_only: true,
            ..Default::default()
        });

        assert!(!side_effect.enable(query));
    }

    #[test]
    fn test_enable_not_prod() {
        env::set_var("APP_ENV", "dev");
        let mock_client = Arc::new(MockStratoClient::new(None));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let query = Arc::new(ScoredPostsQuery {
            in_network_only: false,
            ..Default::default()
        });

        assert!(!side_effect.enable(query));
    }

    #[tokio::test]
    async fn test_run_success() {
        let strato_result = StratoResult::Ok(StratoValue { v: Some(()) });
        let response = serde_json::to_string(&strato_result).unwrap();
        let mock_client = Arc::new(MockStratoClient::new(Some(Ok(response))));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let input = Arc::new(SideEffectInput {
            query: ScoredPostsQuery {
                user_id: 123,
                ..Default::default()
            },
            selected_candidates: vec![
                PostCandidate {
                    tweet_id: 1,
                    ..Default::default()
                },
                PostCandidate {
                    tweet_id: 2,
                    ..Default::default()
                }
            ],
            ..Default::default()
        });

        let result = side_effect.run(input).await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_run_client_error() {
        let mock_client = Arc::new(MockStratoClient::new(Some(Err("Client error".to_string()))));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let input = Arc::new(SideEffectInput {
            query: ScoredPostsQuery {
                user_id: 123,
                ..Default::default()
            },
            selected_candidates: vec![],
            ..Default::default()
        });

        let result = side_effect.run(input).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "Client error");
    }

    #[tokio::test]
    async fn test_run_decode_error() {
        let mock_client = Arc::new(MockStratoClient::new(Some(Ok("invalid".to_string()))));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let input = Arc::new(SideEffectInput {
            query: ScoredPostsQuery {
                user_id: 123,
                ..Default::default()
            },
            selected_candidates: vec![],
            ..Default::default()
        });

        let result = side_effect.run(input).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "error received from strato");
    }

    #[tokio::test]
    async fn test_run_empty_candidates() {
        let strato_result = StratoResult::Ok(StratoValue { v: Some(()) });
        let response = serde_json::to_string(&strato_result).unwrap();
        let mock_client = Arc::new(MockStratoClient::new(Some(Ok(response))));
        let side_effect = CacheRequestInfoSideEffect {
            strato_client: mock_client as Arc<dyn crate::clients::strato_client::StratoClient + Send + Sync>,
        };

        let input = Arc::new(SideEffectInput {
            query: ScoredPostsQuery {
                user_id: 123,
                ..Default::default()
            },
            selected_candidates: vec![],
            ..Default::default()
        });

        let result = side_effect.run(input).await;

        assert!(result.is_ok());
    }
}
