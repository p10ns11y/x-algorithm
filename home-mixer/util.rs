// Stub util module for open source release
// Original implementations excluded for security reasons

pub mod request_util {
    use std::time::{SystemTime, UNIX_EPOCH};

    pub fn generate_request_id() -> String {
        // Simple stub implementation - in real code this would be more sophisticated
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        format!("req_{}", timestamp)
    }
}

pub mod score_normalizer {
    pub fn normalize_score(score: f64) -> f64 {
        // Simple stub implementation
        score.max(0.0).min(1.0)
    }
}

pub mod snowflake {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    pub fn extract_timestamp_from_id(_id: i64) -> Option<i64> {
        // Stub implementation - would extract timestamp from Twitter snowflake ID
        Some(1640995200000) // Some default timestamp
    }

    pub fn duration_since_creation_opt(tweet_id: i64) -> Option<Duration> {
        // Stub implementation - calculate time since tweet creation
        extract_timestamp_from_id(tweet_id)
            .and_then(|ts| SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ts as u64)))
            .and_then(|creation_time| SystemTime::now().duration_since(creation_time).ok())
    }
}

pub mod bloom_filter {
    pub struct BloomFilter;

    impl BloomFilter {
        pub fn new() -> Self {
            BloomFilter
        }

        pub fn contains(&self, _item: &i64) -> bool {
            // Stub implementation - always return false
            false
        }

        pub fn insert(&mut self, _item: i64) {
            // Stub implementation - do nothing
        }
    }
}

pub mod candidates_util {
    use crate::candidate_pipeline::candidate::PostCandidate;

    pub fn deduplicate_candidates(_candidates: Vec<PostCandidate>) -> Vec<PostCandidate> {
        // Stub implementation - return candidates as-is
        _candidates
    }

    pub fn get_related_post_ids(candidate: &PostCandidate) -> Vec<i64> {
        // Stub implementation - return the main tweet ID and any retweeted ID
        let mut ids = vec![candidate.tweet_id];
        if let Some(retweeted_id) = candidate.retweeted_tweet_id {
            ids.push(retweeted_id as i64);
        }
        // Add ancestor IDs
        ids.extend(candidate.ancestors.iter().map(|&id| id as i64));
        ids
    }
}
