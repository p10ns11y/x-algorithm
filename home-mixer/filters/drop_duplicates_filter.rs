use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use std::collections::HashSet;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

pub struct DropDuplicatesFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for DropDuplicatesFilter {
    fn filter<'a>(
        &'a self,
        _query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let mut seen_ids = HashSet::new();
            let mut kept = Vec::new();
            let mut removed = Vec::new();

            for candidate in candidates {
                if seen_ids.insert(candidate.tweet_id) {
                    kept.push(candidate);
                } else {
                    removed.push(candidate);
                }
            }

            Ok(FilterResult { kept, removed })
        })
    }
}
