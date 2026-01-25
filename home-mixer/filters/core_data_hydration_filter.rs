use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

pub struct CoreDataHydrationFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for CoreDataHydrationFilter {
    fn filter<'a>(
        &'a self,
        _query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let (kept, removed) = candidates
                .into_iter()
                .partition(|c| c.author_id != 0 && !c.tweet_text.trim().is_empty());
            Ok(FilterResult { kept, removed })
        })
    }
}
