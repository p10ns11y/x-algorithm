use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::clients::phoenix_retrieval_client::PhoenixRetrievalClient;
use crate::params as p;
use std::sync::Arc;
use tonic::async_trait;
use xai_candidate_pipeline::source::Source;
use xai_home_mixer_proto as pb;

pub struct PhoenixSource {
    pub phoenix_retrieval_client: Arc<dyn PhoenixRetrievalClient + Send + Sync>,
}

#[async_trait]
impl Source<ScoredPostsQuery, PostCandidate> for PhoenixSource {
    fn enable(&self, query: &ScoredPostsQuery) -> bool {
        !query.in_network_only
    }

    #[xai_stats_macro::receive_stats]
    async fn get_candidates(&self, query: &ScoredPostsQuery) -> Result<Vec<PostCandidate>, String> {
        let user_id = query.user_id as u64;

        let sequence = query
            .user_action_sequence
            .as_ref()
            .ok_or_else(|| "PhoenixSource: missing user_action_sequence".to_string())?;

        let response = self
            .phoenix_retrieval_client
            .retrieve(user_id, sequence.clone(), p::PHOENIX_MAX_RESULTS)
            .await
            .map_err(|e| format!("PhoenixSource: {}", e))?;

        let candidates: Vec<PostCandidate> = response
            .top_k_candidates
            .into_iter()
            .flat_map(|scored_candidates| scored_candidates.candidates)
            .filter_map(|scored_candidate| scored_candidate.candidate)
            .map(|tweet_info| PostCandidate {
                tweet_id: tweet_info.tweet_id as i64,
                author_id: tweet_info.author_id,
                in_reply_to_tweet_id: Some(tweet_info.in_reply_to_tweet_id),
                served_type: Some(pb::ServedType::ForYouPhoenixRetrieval),
                ..Default::default()
            })
            .collect();

        Ok(candidates)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tonic::async_trait;
    use crate::candidate_pipeline::query::ScoredPostsQuery;
    use xai_home_mixer_proto as pb;

    // Mock PhoenixRetrievalClient
    struct MockPhoenixRetrievalClient {
        response: Option<Result<xai_recsys_proto::TopKCandidatesResponse, String>>,
    }

    impl MockPhoenixRetrievalClient {
        fn new(response: Option<Result<xai_recsys_proto::TopKCandidatesResponse, String>>) -> Self {
            Self { response }
        }
    }

    #[async_trait]
    impl crate::clients::phoenix_retrieval_client::PhoenixRetrievalClient for MockPhoenixRetrievalClient {
        async fn retrieve(&self, _user_id: u64, _sequence: xai_recsys_proto::UserActionSequence, _max_results: i32) -> Result<xai_recsys_proto::TopKCandidatesResponse, String> {
            self.response.clone().unwrap_or(Err("Mock error".to_string()))
        }
    }

    #[test]
    fn test_enable_in_network_only_false() {
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(None));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            in_network_only: false,
            ..Default::default()
        };

        assert!(source.enable(&query));
    }

    #[test]
    fn test_enable_in_network_only_true() {
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(None));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            in_network_only: true,
            ..Default::default()
        };

        assert!(!source.enable(&query));
    }

    #[tokio::test]
    async fn test_get_candidates_success() {
        let response = xai_recsys_proto::TopKCandidatesResponse {
            top_k_candidates: vec![
                xai_recsys_proto::TopKCandidates {
                    candidates: vec![
                        xai_recsys_proto::ScoredCandidate {
                            candidate: Some(xai_recsys_proto::TweetInfo {
                                tweet_id: 123,
                                author_id: 456,
                                in_reply_to_tweet_id: 789,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }
                    ],
                    ..Default::default()
                }
            ],
            ..Default::default()
        };
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(Some(Ok(response))));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            user_action_sequence: Some(xai_recsys_proto::UserActionSequence::default()),
            ..Default::default()
        };

        let result = source.get_candidates(&query).await;

        assert!(result.is_ok());
        let candidates = result.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].tweet_id, 123);
        assert_eq!(candidates[0].author_id, 456);
        assert_eq!(candidates[0].in_reply_to_tweet_id, Some(789));
        assert_eq!(candidates[0].served_type, Some(pb::ServedType::ForYouPhoenixRetrieval));
    }

    #[tokio::test]
    async fn test_get_candidates_missing_sequence() {
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(None));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            user_action_sequence: None,
            ..Default::default()
        };

        let result = source.get_candidates(&query).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().contains("missing user_action_sequence"));
    }

    #[tokio::test]
    async fn test_get_candidates_client_error() {
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(Some(Err("Client error".to_string()))));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            user_action_sequence: Some(xai_recsys_proto::UserActionSequence::default()),
            ..Default::default()
        };

        let result = source.get_candidates(&query).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Client error"));
    }

    #[tokio::test]
    async fn test_get_candidates_empty_response() {
        let response = xai_recsys_proto::TopKCandidatesResponse {
            top_k_candidates: vec![],
            ..Default::default()
        };
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(Some(Ok(response))));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            user_action_sequence: Some(xai_recsys_proto::UserActionSequence::default()),
            ..Default::default()
        };

        let result = source.get_candidates(&query).await;

        assert!(result.is_ok());
        let candidates = result.unwrap();
        assert_eq!(candidates.len(), 0);
    }

    #[tokio::test]
    async fn test_get_candidates_no_candidate() {
        let response = xai_recsys_proto::TopKCandidatesResponse {
            top_k_candidates: vec![
                xai_recsys_proto::TopKCandidates {
                    candidates: vec![
                        xai_recsys_proto::ScoredCandidate {
                            candidate: None,
                            ..Default::default()
                        }
                    ],
                    ..Default::default()
                }
            ],
            ..Default::default()
        };
        let mock_client = Arc::new(MockPhoenixRetrievalClient::new(Some(Ok(response))));
        let source = PhoenixSource {
            phoenix_retrieval_client: mock_client,
        };

        let query = ScoredPostsQuery {
            user_id: 123,
            user_action_sequence: Some(xai_recsys_proto::UserActionSequence::default()),
            ..Default::default()
        };

        let result = source.get_candidates(&query).await;

        assert!(result.is_ok());
        let candidates = result.unwrap();
        assert_eq!(candidates.len(), 0);
    }
}
