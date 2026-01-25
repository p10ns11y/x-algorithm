use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use std::collections::HashMap;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};

/// Keeps only the highest-scored candidate per branch of a conversation tree
pub struct DedupConversationFilter;

impl Filter<ScoredPostsQuery, PostCandidate> for DedupConversationFilter {
    fn filter<'a>(
        &'a self,
        _query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let mut kept: Vec<PostCandidate> = Vec::new();
            let mut removed: Vec<PostCandidate> = Vec::new();
            let mut best_per_convo: HashMap<u64, (usize, f64)> = HashMap::new();

            for candidate in candidates {
                let conversation_id = get_conversation_id(&candidate);
                let score = candidate.score.unwrap_or(0.0);

                if let Some((kept_idx, best_score)) = best_per_convo.get_mut(&conversation_id) {
                    if score > *best_score {
                        let previous = std::mem::replace(&mut kept[*kept_idx], candidate);
                        removed.push(previous);
                        *best_score = score;
                    } else {
                        removed.push(candidate);
                    }
                } else {
                    let idx = kept.len();
                    best_per_convo.insert(conversation_id, (idx, score));
                    kept.push(candidate);
                }
            }

            Ok(FilterResult { kept, removed })
        })
    }
}

fn get_conversation_id(candidate: &PostCandidate) -> u64 {
    candidate
        .ancestors
        .iter()
        .copied()
        .min()
        .unwrap_or(candidate.tweet_id as u64)
}
