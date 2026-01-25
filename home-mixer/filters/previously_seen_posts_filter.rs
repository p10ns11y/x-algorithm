use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::util::bloom_filter::BloomFilter;
use crate::util::candidates_util::get_related_post_ids;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

/// Filter out previously seen posts using a Bloom Filter and
/// the seen IDs sent in the request directly from the client
pub struct PreviouslySeenPostsFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for PreviouslySeenPostsFilter {
    fn filter<'a>(
        &'a self,
        query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let bloom_filters = query
                .bloom_filter_entries
                .iter()
                .map(BloomFilter::from_entry)
                .collect::<Vec<_>>();

            let (removed, kept): (Vec<_>, Vec<_>) = candidates.into_iter().partition(|c| {
                get_related_post_ids(c).iter().any(|&post_id| {
                    query.seen_ids.contains(&post_id)
                        || bloom_filters
                            .iter()
                            .any(|filter| filter.may_contain(post_id))
                })
            });

            Ok(FilterResult { kept, removed })
        })
    }
}
