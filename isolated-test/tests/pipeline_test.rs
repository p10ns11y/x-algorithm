use std::sync::Arc;
use mockall::automock;

// Local definitions for missing types
pub type UserQuery = ScoredPostsQuery;
pub type PostId = u64;
pub type PipelineError = String;

#[derive(Clone, Debug, Default)]
pub struct ScoredPostsQuery {
    pub user_id: i64,
    pub request_id: String,
    pub user_action_sequence: Option<UserActionSequence>,
    pub user_features: UserFeatures,
    pub in_network_only: bool,
}

pub trait HasRequestId {
    fn request_id(&self) -> &str;
}

impl HasRequestId for ScoredPostsQuery {
    fn request_id(&self) -> &str {
        &self.request_id
    }
}

#[derive(Clone, Debug, Default)]
pub struct UserFeatures {
    pub followed_user_ids: Vec<i64>,
}

#[derive(Clone, Debug, Default)]
pub struct PostCandidate {
    pub tweet_id: PostId,
    pub author_id: u64,
    pub served_type: Option<ServedType>,
}

#[derive(Clone, Debug)]
pub enum ServedType {
    ForYouPhoenixRetrieval,
    ForYouInNetwork,
}

#[derive(Clone, Debug, Default)]
pub struct UserActionSequence {
    // Simplified
}

#[derive(Clone, Debug, Default)]
pub struct TopKCandidatesResponse {
    pub top_k_candidates: Vec<ScoredCandidates>,
}

#[derive(Clone, Debug, Default)]
pub struct ScoredCandidates {
    pub candidates: Vec<ScoredCandidate>,
}

#[derive(Clone, Debug, Default)]
pub struct ScoredCandidate {
    pub candidate: Option<TweetInfo>,
    pub score: f64,
}

#[derive(Clone, Debug, Default)]
pub struct TweetInfo {
    pub tweet_id: PostId,
    pub author_id: u64,
    pub in_reply_to_tweet_id: PostId,
}

// Traits
#[mockall::automock]
#[async_trait::async_trait]
pub trait PhoenixRetriever {
    async fn retrieve(&self, user_id: u64, sequence: UserActionSequence, max_results: i32) -> Result<TopKCandidatesResponse, PipelineError>;
}

#[mockall::automock]
pub trait ThunderSource {
    fn get_candidates(&self, query: &UserQuery) -> Result<Vec<PostCandidate>, PipelineError>;
}

pub struct Channel; // Placeholder

// Simplified pipeline
pub struct ForYouPipeline {
    phoenix_retriever: Arc<dyn PhoenixRetriever + Send + Sync>,
    thunder_source: Arc<dyn ThunderSource + Send + Sync>,
}

impl ForYouPipeline {
    pub fn new(phoenix_retriever: Arc<dyn PhoenixRetriever + Send + Sync>, thunder_source: Arc<dyn ThunderSource + Send + Sync>) -> Self {
        Self {
            phoenix_retriever,
            thunder_source,
        }
    }

    pub async fn process(&self, query: UserQuery) -> Result<Vec<PostCandidate>, PipelineError> {
        let mut candidates = Vec::new();

        // Phoenix retriever (out-of-network)
        if !query.in_network_only {
            if let Some(seq) = &query.user_action_sequence {
                match self.phoenix_retriever.retrieve(query.user_id as u64, seq.clone(), 10).await {
                    Ok(response) => {
                        for scored_candidates in response.top_k_candidates {
                            for scored_candidate in scored_candidates.candidates {
                                if let Some(tweet_info) = scored_candidate.candidate {
                                    candidates.push(PostCandidate {
                                        tweet_id: tweet_info.tweet_id,
                                        author_id: tweet_info.author_id,
                                        served_type: Some(ServedType::ForYouPhoenixRetrieval),
                                        ..Default::default()
                                    });
                                }
                            }
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Thunder source (in-network)
        match self.thunder_source.get_candidates(&query) {
            Ok(mut thunder_candidates) => {
                candidates.append(&mut thunder_candidates);
            }
            Err(e) => return Err(e),
        }

        Ok(candidates)
    }
}


#[tokio::test]
async fn test_pipeline_happy_path() {
    let mut phoenix_mock = MockPhoenixRetriever::new();
    phoenix_mock.expect_retrieve().return_once(|_, _, _| Ok(TopKCandidatesResponse {
        top_k_candidates: vec![ScoredCandidates {
            candidates: vec![ScoredCandidate {
                candidate: Some(TweetInfo {
                    tweet_id: 1,
                    author_id: 100,
                    in_reply_to_tweet_id: 0,
                }),
                score: 0.5,
            }],
        }],
    }));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![PostCandidate {
        tweet_id: 200,
        author_id: 200,
        served_type: Some(ServedType::ForYouInNetwork),
        ..Default::default()
    }]));

    let pipeline = ForYouPipeline::new(Arc::new(phoenix_mock), Arc::new(thunder_mock));

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "test".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: false,
        ..Default::default()
    };

    let candidates = pipeline.process(query).await.unwrap();

    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 2); // Phoenix + Thunder
    assert!(candidates.iter().any(|c| matches!(c.served_type, Some(ServedType::ForYouPhoenixRetrieval))));
    assert!(candidates.iter().any(|c| matches!(c.served_type, Some(ServedType::ForYouInNetwork))));
}

#[tokio::test]
async fn test_pipeline_one_source_empty() {
    let mut phoenix_mock = MockPhoenixRetriever::new();
    phoenix_mock.expect_retrieve().return_once(|_, _, _| Ok(TopKCandidatesResponse::default()));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![PostCandidate {
        tweet_id: 200,
        author_id: 200,
        served_type: Some(ServedType::ForYouInNetwork),
        ..Default::default()
    }]));

    let pipeline = ForYouPipeline::new(Arc::new(phoenix_mock), Arc::new(thunder_mock));

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "test".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: false,
        ..Default::default()
    };

    let candidates = pipeline.process(query).await.unwrap();

    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 1); // Only Thunder
    assert!(candidates.iter().all(|c| matches!(c.served_type, Some(ServedType::ForYouInNetwork))));
}

#[tokio::test]
async fn test_pipeline_error_case() {
    let mut phoenix_mock = MockPhoenixRetriever::new();
    phoenix_mock.expect_retrieve().return_once(|_, _, _| Err("Phoenix error".to_string()));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![]));

    let pipeline = ForYouPipeline::new(Arc::new(phoenix_mock), Arc::new(thunder_mock));

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "test".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: false,
        ..Default::default()
    };

    let result = pipeline.process(query).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err(), "Phoenix error");
}
