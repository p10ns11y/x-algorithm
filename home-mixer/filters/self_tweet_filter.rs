use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

/// Filter that removes tweets where the author is the viewer.
pub struct SelfTweetFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for SelfTweetFilter {
    fn filter<'a>(
        &'a self,
        query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let viewer_id = query.user_id as u64;
            let (kept, removed): (Vec<_>, Vec<_>) = candidates
                .into_iter()
                .partition(|c| c.author_id != viewer_id);

            Ok(FilterResult { kept, removed })
        })
    }
}
