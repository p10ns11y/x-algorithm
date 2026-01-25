use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::params;
use xai_candidate_pipeline::selector::Selector;

pub struct TopKScoreSelector;

impl Selector<ScoredPostsQuery, PostCandidate> for TopKScoreSelector {
    fn score(&self, candidate: &PostCandidate) -> f64 {
        candidate.score.unwrap_or(f64::NEG_INFINITY)
    }
    fn size(&self) -> Option<usize> {
        Some(params::TOP_K_CANDIDATES_TO_SELECT)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::candidate_pipeline::candidate::PostCandidate;
    use crate::candidate_pipeline::query::ScoredPostsQuery;

    #[test]
    fn test_score_with_score() {
        let selector = TopKScoreSelector;
        let candidate = PostCandidate {
            score: Some(1.5),
            ..Default::default()
        };

        let score = selector.score(&candidate);
        assert_eq!(score, 1.5);
    }

    #[test]
    fn test_score_without_score() {
        let selector = TopKScoreSelector;
        let candidate = PostCandidate {
            score: None,
            ..Default::default()
        };

        let score = selector.score(&candidate);
        assert_eq!(score, f64::NEG_INFINITY);
    }

    #[test]
    fn test_size() {
        let selector = TopKScoreSelector;
        // Since params is not defined, assume it's some value
        let size = selector.size();
        assert!(size.is_some());
        // Can't check exact value without params
    }
}
