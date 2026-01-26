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
