use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use std::sync::Arc;
use std::pin::Pin;
use std::future::Future;
use xai_candidate_pipeline::filter::{Filter, FilterResult};
use xai_post_text::{MatchTweetGroup, TokenSequence, TweetTokenizer, UserMutes};

pub struct MutedKeywordFilter {
    pub tokenizer: Arc<TweetTokenizer>,
}

impl MutedKeywordFilter {
    pub fn new() -> Self {
        let tokenizer = TweetTokenizer::new();
        Self {
            tokenizer: Arc::new(tokenizer),
        }
    }
}

impl Filter<ScoredPostsQuery, PostCandidate> for MutedKeywordFilter {
    fn filter<'a>(
        &'a self,
        query: &'a ScoredPostsQuery,
        candidates: Vec<PostCandidate>,
    ) -> Pin<Box<dyn Future<Output = Result<FilterResult<PostCandidate>, String>> + Send + 'a>> {
        Box::pin(async move {
            let muted_keywords = query.user_features.muted_keywords.clone();

            if muted_keywords.is_empty() {
                return Ok(FilterResult {
                    kept: candidates,
                    removed: vec![],
                });
            }

            let tokenized = muted_keywords.iter().map(|k| self.tokenizer.tokenize(k));
            let token_sequences: Vec<TokenSequence> = tokenized.collect::<Vec<_>>();
            let user_mutes = UserMutes::new(token_sequences);
            let matcher = MatchTweetGroup::new(user_mutes);

            let mut kept = Vec::new();
            let mut removed = Vec::new();

            for candidate in candidates {
                let tweet_text_token_sequence = self.tokenizer.tokenize(&candidate.tweet_text);
                if matcher.matches(&tweet_text_token_sequence) {
                    // Matches muted keywords - should be removed/filtered out
                    removed.push(candidate);
                } else {
                    // Does not match muted keywords - keep it
                    kept.push(candidate);
                }
            }

            Ok(FilterResult { kept, removed })
        })
    }
}
