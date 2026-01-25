use async_trait::async_trait;

// Mock user data
#[derive(Clone, Debug, Default)]
pub struct User {
    pub id: i64,
    pub username: String,
    pub display_name: String,
    pub verified: bool,
}

#[async_trait]
pub trait GizmoduckClient: Send + Sync {
    async fn get_user(&self, user_id: i64) -> Result<User, String>;
    async fn get_users(&self, user_ids: Vec<i64>) -> Result<Vec<User>, String>;
}

pub struct ProdGizmoduckClient;

impl ProdGizmoduckClient {
    pub async fn new() -> Result<Self, String> {
        Ok(ProdGizmoduckClient)
    }
}

#[async_trait]
impl GizmoduckClient for ProdGizmoduckClient {
    async fn get_user(&self, user_id: i64) -> Result<User, String> {
        // Mock user data
        let user = User {
            id: user_id,
            username: format!("user{}", user_id),
            display_name: format!("User {}", user_id),
            verified: user_id % 10 == 0, // Every 10th user is verified
        };
        Ok(user)
    }

    async fn get_users(&self, user_ids: Vec<i64>) -> Result<Vec<User>, String> {
        let mut users = Vec::new();
        for user_id in user_ids {
            users.push(self.get_user(user_id).await?);
        }
        Ok(users)
    }
}
