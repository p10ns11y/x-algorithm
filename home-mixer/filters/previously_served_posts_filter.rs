use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::util::candidates_util::get_related_post_ids;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

pub struct PreviouslyServedPostsFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for PreviouslyServedPostsFilter {
    fn enable(&self, query: &ScoredPostsQuery) -> bool {
        query.is_bottom_request
    }

    fn filter<'a>(
        &'a self,
        query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let (removed, kept): (Vec<_>, Vec<_>) = candidates.into_iter().partition(|c| {
                get_related_post_ids(c)
                    .iter()
                    .any(|id| query.served_ids.contains(id))
            });

            Ok(FilterResult { kept, removed })
        })
    }
}
