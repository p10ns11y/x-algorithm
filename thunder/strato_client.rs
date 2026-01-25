use std::collections::HashMap;

// Local implementation of StratoClient for Thunder
pub struct StratoClient {
    following_lists: HashMap<i64, Vec<i64>>,
}

impl StratoClient {
    pub fn new() -> Self {
        let mut following_lists = HashMap::new();
        // Add some mock data for testing
        following_lists.insert(1, vec![2, 3, 4, 5]);
        following_lists.insert(2, vec![1, 3, 6, 7]);
        following_lists.insert(3, vec![1, 2, 4, 8]);
        following_lists.insert(4, vec![1, 3, 5, 9]);
        following_lists.insert(5, vec![2, 4, 6, 10]);

        StratoClient { following_lists }
    }

    pub fn fetch_following_list(&self, user_id: i64, _max_size: i32) -> Vec<i64> {
        self.following_lists.get(&user_id).cloned().unwrap_or_default()
    }
}
