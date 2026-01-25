use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use std::collections::HashSet;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

/// Filters out subscription-only posts from authors the viewer is not subscribed to.
pub struct IneligibleSubscriptionFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for IneligibleSubscriptionFilter {
    fn filter<'a>(
        &'a self,
        query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let subscribed_user_ids: HashSet<u64> = query
                .user_features
                .subscribed_user_ids
                .iter()
                .map(|id| *id as u64)
                .collect();

            let (kept, removed): (Vec<_>, Vec<_>) =
                candidates
                    .into_iter()
                    .partition(|candidate| match candidate.subscription_author_id {
                        Some(author_id) => subscribed_user_ids.contains(&author_id),
                        None => true,
                    });

            Ok(FilterResult { kept, removed })
        })
    }
}
