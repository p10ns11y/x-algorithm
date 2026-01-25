use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use tonic::async_trait;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

/// Filter that removes tweets where the author is the viewer.
pub struct SelfTweetFilter;

#[async_trait]
impl Filter<ScoredPostsQuery, PostCandidate> for SelfTweetFilter {
    async fn filter(
        &self,
        query: &ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Result<FilterResult<PostCandidate>, String> {
        let viewer_id = query.user_id as u64;
        let (kept, removed): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .partition(|c| c.author_id != viewer_id);

        Ok(FilterResult { kept, removed })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::async_trait;
    use crate::candidate_pipeline::candidate::PostCandidate;
    use crate::candidate_pipeline::query::ScoredPostsQuery;

    #[tokio::test]
    async fn test_filter_removes_self_tweets() {
        let filter = SelfTweetFilter;

        let candidates = vec![
            PostCandidate {
                tweet_id: 1,
                author_id: 123, // self
                ..Default::default()
            },
            PostCandidate {
                tweet_id: 2,
                author_id: 456, // other
                ..Default::default()
            },
            PostCandidate {
                tweet_id: 3,
                author_id: 123, // self
                ..Default::default()
            }
        ];

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = filter.filter(&query, candidates).await;

        assert!(result.is_ok());
        let filter_result = result.unwrap();
        assert_eq!(filter_result.kept.len(), 1);
        assert_eq!(filter_result.kept[0].tweet_id, 2);
        assert_eq!(filter_result.removed.len(), 2);
    }

    #[tokio::test]
    async fn test_filter_no_self_tweets() {
        let filter = SelfTweetFilter;

        let candidates = vec![
            PostCandidate {
                tweet_id: 1,
                author_id: 456,
                ..Default::default()
            },
            PostCandidate {
                tweet_id: 2,
                author_id: 789,
                ..Default::default()
            }
        ];

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = filter.filter(&query, candidates).await;

        assert!(result.is_ok());
        let filter_result = result.unwrap();
        assert_eq!(filter_result.kept.len(), 2);
        assert_eq!(filter_result.removed.len(), 0);
    }

    #[tokio::test]
    async fn test_filter_empty_candidates() {
        let filter = SelfTweetFilter;

        let candidates = vec![];

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = filter.filter(&query, candidates).await;

        assert!(result.is_ok());
        let filter_result = result.unwrap();
        assert_eq!(filter_result.kept.len(), 0);
        assert_eq!(filter_result.removed.len(), 0);
    }

    #[tokio::test]
    async fn test_filter_all_self_tweets() {
        let filter = SelfTweetFilter;

        let candidates = vec![
            PostCandidate {
                tweet_id: 1,
                author_id: 123,
                ..Default::default()
            },
            PostCandidate {
                tweet_id: 2,
                author_id: 123,
                ..Default::default()
            }
        ];

        let query = ScoredPostsQuery {
            user_id: 123,
            ..Default::default()
        };

        let result = filter.filter(&query, candidates).await;

        assert!(result.is_ok());
        let filter_result = result.unwrap();
        assert_eq!(filter_result.kept.len(), 0);
        assert_eq!(filter_result.removed.len(), 2);
    }
}
