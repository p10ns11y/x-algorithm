use async_trait::async_trait;
use std::collections::HashMap;

// Mock user data
#[derive(Clone, Debug, Default)]
pub struct UserFeatures {
    pub user_id: i64,
    pub followed_user_ids: Vec<i64>,
    pub username: String,
    pub is_verified: bool,
    // Add other user features as needed
}

#[async_trait]
pub trait StratoClient: Send + Sync {
    async fn fetch_following_list(&self, user_id: i64, max_size: i32) -> Result<Vec<i64>, String>;
    async fn get_user_features(&self, user_id: i64) -> Result<UserFeatures, String>;
}

pub struct ProdStratoClient;

impl ProdStratoClient {
    pub async fn new() -> Result<Self, String> {
        Ok(ProdStratoClient)
    }
}

#[async_trait]
impl StratoClient for ProdStratoClient {
    async fn fetch_following_list(&self, user_id: i64, _max_size: i32) -> Result<Vec<i64>, String> {
        // Mock following relationships
        let mock_following = match user_id {
            1 => vec![2, 3, 4, 5], // User 1 follows users 2, 3, 4, 5
            2 => vec![1, 3, 6],
            3 => vec![1, 2, 4],
            _ => vec![1, 2, 3], // Default following list
        };
        Ok(mock_following)
    }

    async fn get_user_features(&self, user_id: i64) -> Result<UserFeatures, String> {
        // Mock user features
        let features = UserFeatures {
            user_id,
            followed_user_ids: self.fetch_following_list(user_id, 100).await.unwrap_or_default(),
            username: format!("user{}", user_id),
            is_verified: user_id % 10 == 0, // Every 10th user is verified
        };
        Ok(features)
    }
}

// Simple in-memory implementation for Thunder
pub struct LocalStratoClient {
    following_lists: HashMap<i64, Vec<i64>>,
}

impl LocalStratoClient {
    pub fn new() -> Self {
        let mut following_lists = HashMap::new();
        // Add some mock data
        following_lists.insert(1, vec![2, 3, 4]);
        following_lists.insert(2, vec![1, 3, 5]);
        following_lists.insert(3, vec![1, 2, 4]);

        LocalStratoClient { following_lists }
    }

    pub fn fetch_following_list_sync(&self, user_id: i64, _max_size: i32) -> Vec<i64> {
        self.following_lists.get(&user_id).cloned().unwrap_or_default()
    }
}
