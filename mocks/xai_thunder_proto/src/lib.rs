// Mock implementation of xai_thunder_proto

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LightPost {
    pub post_id: String,
    pub author_id: String,
    pub created_at: i64,
    pub in_reply_to_post_id: Option<String>,
    pub in_reply_to_user_id: Option<String>,
    pub is_retweet: bool,
    pub is_reply: bool,
    pub source_post_id: Option<String>,
    pub source_user_id: Option<String>,
    pub has_video: bool,
    pub conversation_id: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TweetDeleteEvent {
    pub post_id: String,
    pub deleted_at: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TweetCreateEvent {
    pub tweet_id: String,
    pub user_id: String,
    pub content: String,
    pub timestamp: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct GetInNetworkPostsRequest {
    pub user_id: String,
    pub max_results: i32,
    pub excluded_user_ids: Vec<String>,
    pub exclude_tweet_ids: Vec<String>,
    pub following_user_ids: Vec<String>,
    pub is_video_request: bool,
    pub debug: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct GetInNetworkPostsResponse {
    pub posts: Vec<LightPost>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct InNetworkEvent {
    pub event_variant: Option<in_network_event::EventVariant>,
}

impl InNetworkEvent {
    pub fn decode(data: &[u8]) -> Result<Self, prost::DecodeError> {
        // Mock implementation - just return empty event
        Ok(Self {
            event_variant: None,
        })
    }
}

pub mod in_network_event {
    use super::*;

    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    pub enum EventVariant {
        TweetCreate(super::TweetCreateEvent),
        TweetDelete(super::TweetDeleteEvent),
    }

    #[derive(Debug, Clone)]
    pub struct InNetworkEventServiceClient<T> {
        _phantom: std::marker::PhantomData<T>,
    }

    impl<T> InNetworkEventServiceClient<T> {
        pub fn new(_channel: T) -> Self {
            Self {
                _phantom: std::marker::PhantomData,
            }
        }
    }
}

pub mod in_network_posts_service_server {
    use super::*;

    pub trait InNetworkPostsService {
        type GetInNetworkPostsStream: futures::Stream<Item = Result<super::GetInNetworkPostsResponse, tonic::Status>>;
    }

    #[derive(Debug, Clone)]
    pub struct InNetworkPostsServiceServer<T> {
        _phantom: std::marker::PhantomData<T>,
    }

    impl<T> InNetworkPostsServiceServer<T> {
        pub fn new(_service: T) -> Self {
            Self {
                _phantom: std::marker::PhantomData,
            }
        }
    }
}
