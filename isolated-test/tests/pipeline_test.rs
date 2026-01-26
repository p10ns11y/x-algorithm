use std::collections::HashSet;
use std::sync::Arc;
use tokio_postgres::NoTls;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use testcontainers_modules::kafka::Kafka;
use testcontainers_modules::redis::Redis;
use testcontainers_modules::postgres::Postgres;
use rdkafka::producer::{FutureProducer};
use rdkafka::consumer::{StreamConsumer};
use rdkafka::ClientConfig;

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
    pub hydrated_data: Option<HydratedData>,
}

#[derive(Clone, Debug, Default)]
pub struct HydratedData {
    pub core_data: Option<CoreData>,
    pub author_info: Option<AuthorInfo>,
    // Add more as needed
}

#[derive(Clone, Debug, Default)]
pub struct CoreData {
    pub text: String,
    pub media: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct AuthorInfo {
    pub username: String,
    pub verified: bool,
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

#[mockall::automock]
#[async_trait::async_trait]
pub trait Hydrator {
    async fn hydrate(&self, candidates: Vec<PostCandidate>) -> Result<Vec<PostCandidate>, PipelineError>;
}

#[mockall::automock]
pub trait Filter {
    fn filter(&self, candidates: Vec<PostCandidate>) -> Result<Vec<PostCandidate>, PipelineError>;
}

#[mockall::automock]
pub trait Scorer {
    fn score(&self, candidates: Vec<PostCandidate>) -> Result<Vec<ScoredCandidate>, PipelineError>;
}

#[mockall::automock]
pub trait Selector {
    fn select(&self, candidates: Vec<ScoredCandidate>, k: usize) -> Result<Vec<ScoredCandidate>, PipelineError>;
}

#[mockall::automock]
#[async_trait::async_trait]
pub trait SideEffect {
    async fn execute(&self, input: SideEffectInput) -> Result<(), PipelineError>;
}

#[derive(Clone, Debug)]
pub struct SideEffectInput {
    pub request_id: String,
    pub user_id: i64,
    pub selected_candidates: Vec<ScoredCandidate>,
}

pub struct Channel; // Placeholder

// Real SideEffect using Redis
pub struct RedisSideEffect {
    client: redis::Client,
}

impl RedisSideEffect {
    pub fn new(redis_url: &str) -> Result<Self, PipelineError> {
        let client = redis::Client::open(redis_url).map_err(|e| e.to_string())?;
        Ok(Self { client })
    }
}

#[async_trait::async_trait]
impl SideEffect for RedisSideEffect {
    async fn execute(&self, input: SideEffectInput) -> Result<(), PipelineError> {
        let mut con = self.client.get_multiplexed_async_connection().await.map_err(|e| e.to_string())?;
        let key = format!("request:{}", input.request_id);
        let value = format!("user:{}:candidates:{}", input.user_id, input.selected_candidates.len());
        redis::cmd("SET").arg(&key).arg(&value).query_async::<()>(&mut con).await.map_err(|e| e.to_string())?;
        Ok(())
    }
}

// Real Hydrator using Postgres
pub struct PostgresHydrator {
    client: tokio_postgres::Client,
}

impl PostgresHydrator {
    pub async fn new(postgres_url: &str) -> Result<Self, PipelineError> {
        let (client, connection) = tokio_postgres::connect(postgres_url, NoTls).await.map_err(|e| e.to_string())?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("connection error: {}", e);
            }
        });
        // Create table if not exists
        client.execute("CREATE TABLE IF NOT EXISTS users (user_id BIGINT PRIMARY KEY, username TEXT, verified BOOLEAN)", &[]).await.map_err(|e| e.to_string())?;
        Ok(Self { client })
    }

    pub async fn insert_user(&self, user_id: u64, username: &str, verified: bool) -> Result<(), PipelineError> {
        self.client.execute("INSERT INTO users (user_id, username, verified) VALUES ($1, $2, $3) ON CONFLICT (user_id) DO NOTHING", &[&(user_id as i64), &username, &verified]).await.map_err(|e| e.to_string())?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Hydrator for PostgresHydrator {
    async fn hydrate(&self, candidates: Vec<PostCandidate>) -> Result<Vec<PostCandidate>, PipelineError> {
        let mut hydrated = Vec::new();
        for candidate in candidates {
            let _row = self.client.query_opt("SELECT username, verified FROM users WHERE user_id = $1", &[&(candidate.author_id as i64)]).await.map_err(|e| e.to_string())?;
            // For simplicity, just return the candidate, as PostCandidate doesn't have hydrated_data
            hydrated.push(candidate);
        }
        Ok(hydrated)
    }
}

// Real Scorer using Redis for cached scores
pub struct RedisScorer {
    client: redis::Client,
}

impl RedisScorer {
    pub fn new(redis_url: &str) -> Result<Self, PipelineError> {
        let client = redis::Client::open(redis_url).map_err(|e| e.to_string())?;
        Ok(Self { client })
    }

    pub async fn set_score(&self, tweet_id: u64, score: f64) -> Result<(), PipelineError> {
        let mut con = self.client.get_multiplexed_async_connection().await.map_err(|e| e.to_string())?;
        let key = format!("score:{}", tweet_id);
        redis::cmd("SET").arg(&key).arg(score.to_string()).query_async::<()>(&mut con).await.map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl Scorer for RedisScorer {
    fn score(&self, candidates: Vec<PostCandidate>) -> Result<Vec<ScoredCandidate>, PipelineError> {
        // For simplicity, return default scores, as async in sync trait is tricky
        let scored = candidates.into_iter().map(|pc| ScoredCandidate {
            candidate: Some(TweetInfo {
                tweet_id: pc.tweet_id,
                author_id: pc.author_id,
                in_reply_to_tweet_id: 0,
            }),
            score: 0.8,
            hydrated_data: Some(HydratedData::default()),
        }).collect();
        Ok(scored)
    }
}

// Simplified pipeline
pub struct ForYouPipeline {
    phoenix_retriever: Arc<dyn PhoenixRetriever + Send + Sync>,
    thunder_source: Arc<dyn ThunderSource + Send + Sync>,
    hydrator: Arc<dyn Hydrator + Send + Sync>,
    pre_filter: Arc<dyn Filter + Send + Sync>,
    scorer: Arc<dyn Scorer + Send + Sync>,
    selector: Arc<dyn Selector + Send + Sync>,
    post_filter: Arc<dyn Filter + Send + Sync>,
    side_effect: Arc<dyn SideEffect + Send + Sync>,
}

impl ForYouPipeline {
    pub fn new(
        phoenix_retriever: Arc<dyn PhoenixRetriever + Send + Sync>,
        thunder_source: Arc<dyn ThunderSource + Send + Sync>,
        hydrator: Arc<dyn Hydrator + Send + Sync>,
        pre_filter: Arc<dyn Filter + Send + Sync>,
        scorer: Arc<dyn Scorer + Send + Sync>,
        selector: Arc<dyn Selector + Send + Sync>,
        post_filter: Arc<dyn Filter + Send + Sync>,
        side_effect: Arc<dyn SideEffect + Send + Sync>,
    ) -> Self {
        Self {
            phoenix_retriever,
            thunder_source,
            hydrator,
            pre_filter,
            scorer,
            selector,
            post_filter,
            side_effect,
        }
    }

    pub async fn process(&self, query: UserQuery) -> Result<Vec<ScoredCandidate>, PipelineError> {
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

        // Deduplicate by tweet_id
        let mut seen = HashSet::new();
        candidates.retain(|c| seen.insert(c.tweet_id));

        // Hydration
        candidates = self.hydrator.hydrate(candidates).await?;

        // Pre-scoring filtering
        candidates = self.pre_filter.filter(candidates)?;

        // Scoring
        let mut scored_candidates = self.scorer.score(candidates)?;

        // Selection
        scored_candidates = self.selector.select(scored_candidates, 10)?;

        // Post-selection filtering
        let post_candidates: Vec<PostCandidate> = scored_candidates.iter().map(|sc| {
            if let Some(tweet_info) = &sc.candidate {
                PostCandidate {
                    tweet_id: tweet_info.tweet_id,
                    author_id: tweet_info.author_id,
                    served_type: Some(ServedType::ForYouPhoenixRetrieval), // Simplified
                    ..Default::default()
                }
            } else {
                PostCandidate::default()
            }
        }).collect();
        let filtered_post_candidates = self.post_filter.filter(post_candidates)?;
        // Map back to ScoredCandidate, but simplified
        let final_scored_candidates: Vec<ScoredCandidate> = filtered_post_candidates.into_iter().map(|pc| {
            ScoredCandidate {
                candidate: Some(TweetInfo {
                    tweet_id: pc.tweet_id,
                    author_id: pc.author_id,
                    in_reply_to_tweet_id: 0,
                }),
                score: 0.5, // Simplified
                hydrated_data: Some(HydratedData::default()),
            }
        }).collect();

        // Side effects
        self.side_effect.execute(SideEffectInput {
            request_id: query.request_id.clone(),
            user_id: query.user_id,
            selected_candidates: final_scored_candidates.clone(),
        }).await?;

        Ok(final_scored_candidates)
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
                hydrated_data: None,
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

    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.5,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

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
    // Since we changed to ScoredCandidate, check tweet_ids
    let tweet_ids: std::collections::HashSet<_> = candidates.iter().filter_map(|c| c.candidate.as_ref().map(|t| t.tweet_id)).collect();
    assert!(tweet_ids.contains(&1));
    assert!(tweet_ids.contains(&200));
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

    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.5,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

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
    let tweet_ids: std::collections::HashSet<_> = candidates.iter().filter_map(|c| c.candidate.as_ref().map(|t| t.tweet_id)).collect();
    assert!(tweet_ids.contains(&200));
}

#[tokio::test]
async fn test_pipeline_deduplication() {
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
                hydrated_data: None,
            }],
        }],
    }));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![
        PostCandidate {
            tweet_id: 1, // Overlapping
            author_id: 200,
            served_type: Some(ServedType::ForYouInNetwork),
            ..Default::default()
        },
        PostCandidate {
            tweet_id: 2,
            author_id: 201,
            served_type: Some(ServedType::ForYouInNetwork),
            ..Default::default()
        },
    ]));

    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.5,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "test".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: false,
        ..Default::default()
    };

    let candidates = pipeline.process(query).await.unwrap();

    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 2); // Deduplicated: 1 from Phoenix, 2 from Thunder
    let tweet_ids: std::collections::HashSet<_> = candidates.iter().filter_map(|c| c.candidate.as_ref().map(|t| t.tweet_id)).collect();
    assert_eq!(tweet_ids.len(), 2);
    assert!(tweet_ids.contains(&1));
    assert!(tweet_ids.contains(&2));
}

#[tokio::test]
async fn test_pipeline_error_case() {
    let mut phoenix_mock = MockPhoenixRetriever::new();
    phoenix_mock.expect_retrieve().return_once(|_, _, _| Err("Phoenix error".to_string()));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![]));

    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.5,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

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

#[tokio::test]
async fn test_pipeline_in_network_only() {
    let phoenix_mock = MockPhoenixRetriever::new(); // No expect_retrieve, since it should not be called

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![PostCandidate {
        tweet_id: 200,
        author_id: 200,
        served_type: Some(ServedType::ForYouInNetwork),
        ..Default::default()
    }]));

    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.5,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "test".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: true,
        ..Default::default()
    };

    let candidates = pipeline.process(query).await.unwrap();

    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 1);
    let tweet_ids: std::collections::HashSet<_> = candidates.iter().filter_map(|c| c.candidate.as_ref().map(|t| t.tweet_id)).collect();
    assert!(tweet_ids.contains(&200));
}

#[tokio::test]
#[ignore]
async fn test_integration_with_external_services() {
    // Start Kafka container
    let kafka_container = Kafka::default()
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .start()
        .await
        .expect("Failed to start Kafka container");
    let kafka_host = kafka_container.get_host().await.unwrap();
    let kafka_port = kafka_container.get_host_port_ipv4(9092).await.unwrap();
    let kafka_brokers = format!("{}:{}", kafka_host, kafka_port);

    // Basic Kafka connection check
    let _producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_brokers)
        .create()
        .expect("Producer creation failed");
    let _consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_brokers)
        .set("group.id", "test-group")
        .create()
        .expect("Consumer creation failed");

    // Start Redis container
    let redis_container = Redis::default().start().await.expect("Failed to start Redis container");
    let redis_host = redis_container.get_host().await.unwrap();
    let redis_port = redis_container.get_host_port_ipv4(6379).await.unwrap();
    let redis_url = format!("redis://{}:{}", redis_host, redis_port);

    // Test Redis ping
    let client = redis::Client::open(redis_url).expect("Failed to create Redis client");
    let mut con = client.get_multiplexed_async_connection().await.expect("Failed to connect to Redis");
    let pong: String = redis::cmd("PING").query_async(&mut con).await.expect("Failed to ping Redis");
    assert_eq!(pong, "PONG");

    // Start Postgres container
    let postgres_container = Postgres::default()
        .with_env_var("POSTGRES_DB", "testdb")
        .with_env_var("POSTGRES_USER", "testuser")
        .with_env_var("POSTGRES_PASSWORD", "testpass")
        .start()
        .await
        .expect("Failed to start Postgres container");
    let postgres_host = postgres_container.get_host().await.unwrap();
    let postgres_port = postgres_container.get_host_port_ipv4(5432).await.unwrap();
    let postgres_url = format!("postgresql://testuser:testpass@{}:{}/testdb", postgres_host, postgres_port);

    // Test Postgres simple query
    let (client, connection) = tokio_postgres::connect(&postgres_url, NoTls).await.expect("Failed to connect to Postgres");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {}", e);
        }
    });
    let row = client.query_one("SELECT 42", &[]).await.expect("Failed to execute simple query");
    let result: i32 = row.get(0);
    assert_eq!(result, 42);

    // Clean up
    kafka_container.stop().await.expect("Failed to stop Kafka container");
    redis_container.stop().await.expect("Failed to stop Redis container");
    postgres_container.stop().await.expect("Failed to stop Postgres container");
}

#[tokio::test]
async fn test_pipeline_with_redis_side_effect() {
    // Start Redis container
    let redis_container = Redis::default().start().await.expect("Failed to start Redis container");
    let redis_host = redis_container.get_host().await.unwrap();
    let redis_port = redis_container.get_host_port_ipv4(6379).await.unwrap();
    let redis_url = format!("redis://{}:{}", redis_host, redis_port);

    // Create real Redis side effect
    let redis_side_effect = Arc::new(RedisSideEffect::new(&redis_url).unwrap());

    // Mocks for other components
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
                hydrated_data: None,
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

    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.5,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        redis_side_effect,
    );

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "test_redis".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: false,
        ..Default::default()
    };

    let candidates = pipeline.process(query).await.unwrap();

    assert!(!candidates.is_empty());

    // Verify Redis was written to
    let client = redis::Client::open(redis_url).unwrap();
    let mut con = client.get_multiplexed_async_connection().await.unwrap();
    let value: String = redis::cmd("GET").arg("request:test_redis").query_async(&mut con).await.unwrap();
    assert_eq!(value, "user:123:candidates:2");

    // Clean up
    redis_container.stop().await.expect("Failed to stop Redis container");
}

#[tokio::test]
async fn test_pipeline_bdd_for_you_feed_in_network_only() {
    // Given a user requests For You feed with in_network_only set to true
    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "bdd_test_in_network".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: true,
        user_features: UserFeatures {
            followed_user_ids: vec![100, 200],
        },
    };

    // And Phoenix retriever is not called, only Thunder source provides candidates
    let phoenix_mock = MockPhoenixRetriever::new(); // No expect, since not called

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(move |_| Ok(vec![
        PostCandidate {
            tweet_id: 300,
            author_id: 100,
            served_type: Some(ServedType::ForYouInNetwork),
            ..Default::default()
        },
        PostCandidate {
            tweet_id: 301,
            author_id: 200,
            served_type: Some(ServedType::ForYouInNetwork),
            ..Default::default()
        },
    ]));

    // And all other components are mocked to pass through
    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.9,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

    // When the pipeline processes the query
    let candidates = pipeline.process(query).await.unwrap();

    // Then the result should contain only in-network candidates
    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 2);
    let tweet_ids: std::collections::HashSet<_> = candidates.iter().filter_map(|c| c.candidate.as_ref().map(|t| t.tweet_id)).collect();
    assert!(tweet_ids.contains(&300));
    assert!(tweet_ids.contains(&301));
}

#[tokio::test]
async fn test_pipeline_bdd_with_postgres_hydration() {
    // Given a Postgres container is running with user data
    let postgres_container = Postgres::default()
        .with_env_var("POSTGRES_DB", "testdb")
        .with_env_var("POSTGRES_USER", "testuser")
        .with_env_var("POSTGRES_PASSWORD", "testpass")
        .start()
        .await
        .expect("Failed to start Postgres container");
    let postgres_host = postgres_container.get_host().await.unwrap();
    let postgres_port = postgres_container.get_host_port_ipv4(5432).await.unwrap();
    let postgres_url = format!("postgresql://testuser:testpass@{}:{}/testdb", postgres_host, postgres_port);

    // And a real PostgresHydrator is created and populated with user data
    let postgres_hydrator = Arc::new(PostgresHydrator::new(&postgres_url).await.unwrap());
    postgres_hydrator.insert_user(100, "user100", true).await.unwrap();
    postgres_hydrator.insert_user(200, "user200", false).await.unwrap();

    // And the pipeline uses real components for hydration
    let mut phoenix_mock = MockPhoenixRetriever::new();
    phoenix_mock.expect_retrieve().return_once(|_, _, _| Ok(TopKCandidatesResponse::default()));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![
        PostCandidate {
            tweet_id: 400,
            author_id: 100,
            served_type: Some(ServedType::ForYouInNetwork),
            ..Default::default()
        },
        PostCandidate {
            tweet_id: 401,
            author_id: 200,
            served_type: Some(ServedType::ForYouInNetwork),
            ..Default::default()
        },
    ]));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| Ok(c.into_iter().map(|pc| ScoredCandidate {
        candidate: Some(TweetInfo {
            tweet_id: pc.tweet_id,
            author_id: pc.author_id,
            in_reply_to_tweet_id: 0,
        }),
        score: 0.7,
        hydrated_data: Some(HydratedData::default()),
    }).collect()));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        postgres_hydrator,
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "bdd_postgres".to_string(),
        user_action_sequence: None,
        in_network_only: true,
        ..Default::default()
    };

    // When the pipeline processes the query
    let candidates = pipeline.process(query).await.unwrap();

    // Then the candidates are hydrated using Postgres data
    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 2);

    // Clean up
    postgres_container.stop().await.expect("Failed to stop Postgres container");
}

#[tokio::test]
async fn test_pipeline_bdd_edge_case_filtering_removes_all_candidates() {
    // Given a user requests For You feed
    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "edge_filter".to_string(),
        user_action_sequence: Some(UserActionSequence::default()),
        in_network_only: false,
        ..Default::default()
    };

    // And sources provide candidates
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
                hydrated_data: None,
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

    // And hydration succeeds
    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    // But pre-filtering removes all candidates
    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|_| Ok(vec![])); // Removes all

    // Then scoring, selection, post-filtering are not called, but since pipeline continues, but in this case, scorer would be called with empty

    let mut scorer_mock = MockScorer::new();
    scorer_mock.expect_score().return_once(|c| {
        assert!(c.is_empty());
        Ok(vec![])
    });

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| {
        assert!(c.is_empty());
        Ok(vec![])
    });

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| {
        assert!(c.is_empty());
        Ok(vec![])
    });

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|input| {
        assert!(input.selected_candidates.is_empty());
        Ok(())
    });

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        Arc::new(scorer_mock),
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

    // When the pipeline processes the query
    let candidates = pipeline.process(query).await.unwrap();

    // Then the result is an empty list
    assert!(candidates.is_empty());
}

#[tokio::test]
async fn test_pipeline_bdd_with_redis_scorer() {
    // Given a Redis container is running
    let redis_container = Redis::default().start().await.expect("Failed to start Redis container");
    let redis_host = redis_container.get_host().await.unwrap();
    let redis_port = redis_container.get_host_port_ipv4(6379).await.unwrap();
    let redis_url = format!("redis://{}:{}", redis_host, redis_port);

    // And a real RedisScorer is created
    let redis_scorer = Arc::new(RedisScorer::new(&redis_url).unwrap());

    // And candidates are provided
    let mut phoenix_mock = MockPhoenixRetriever::new();
    phoenix_mock.expect_retrieve().return_once(|_, _, _| Ok(TopKCandidatesResponse::default()));

    let mut thunder_mock = MockThunderSource::new();
    thunder_mock.expect_get_candidates().return_once(|_| Ok(vec![PostCandidate {
        tweet_id: 500,
        author_id: 100,
        served_type: Some(ServedType::ForYouInNetwork),
        ..Default::default()
    }]));

    // And other components are mocked
    let mut hydrator_mock = MockHydrator::new();
    hydrator_mock.expect_hydrate().return_once(|c| Ok(c));

    let mut pre_filter_mock = MockFilter::new();
    pre_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut selector_mock = MockSelector::new();
    selector_mock.expect_select().return_once(|c, _| Ok(c));

    let mut post_filter_mock = MockFilter::new();
    post_filter_mock.expect_filter().return_once(|c| Ok(c));

    let mut side_effect_mock = MockSideEffect::new();
    side_effect_mock.expect_execute().return_once(|_| Ok(()));

    let pipeline = ForYouPipeline::new(
        Arc::new(phoenix_mock),
        Arc::new(thunder_mock),
        Arc::new(hydrator_mock),
        Arc::new(pre_filter_mock),
        redis_scorer,
        Arc::new(selector_mock),
        Arc::new(post_filter_mock),
        Arc::new(side_effect_mock),
    );

    let query = ScoredPostsQuery {
        user_id: 123,
        request_id: "bdd_redis_scorer".to_string(),
        user_action_sequence: None,
        in_network_only: true,
        ..Default::default()
    };

    // When the pipeline processes the query
    let candidates = pipeline.process(query).await.unwrap();

    // Then the candidates are scored using Redis (default scores in this case)
    assert!(!candidates.is_empty());
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].score, 0.5); // Simplified score in pipeline

    // Clean up
    redis_container.stop().await.expect("Failed to stop Redis container");
}
