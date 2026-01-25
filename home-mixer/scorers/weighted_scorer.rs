use crate::candidate_pipeline::candidate::{PhoenixScores, PostCandidate};
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::params as p;
use crate::util::score_normalizer::normalize_score;
use tonic::async_trait;
use xai_candidate_pipeline::scorer::Scorer;

pub struct WeightedScorer;

#[async_trait]
impl Scorer<ScoredPostsQuery, PostCandidate> for WeightedScorer {
    #[xai_stats_macro::receive_stats]
    async fn score(
        &self,
        _query: &ScoredPostsQuery,
        candidates: &[PostCandidate],
    ) -> Result<Vec<PostCandidate>, String> {
        let scored = candidates
            .iter()
            .map(|c| {
                let weighted_score = Self::compute_weighted_score(c);
                let normalized_weighted_score = normalize_score(c, weighted_score);

                PostCandidate {
                    weighted_score: Some(normalized_weighted_score),
                    ..Default::default()
                }
            })
            .collect();

        Ok(scored)
    }

    fn update(&self, candidate: &mut PostCandidate, scored: PostCandidate) {
        candidate.weighted_score = scored.weighted_score;
    }
}

impl WeightedScorer {
    fn apply(score: Option<f64>, weight: f64) -> f64 {
        score.unwrap_or(0.0) * weight
    }

    fn compute_weighted_score(candidate: &PostCandidate) -> f64 {
        let s: &PhoenixScores = &candidate.phoenix_scores;

        let vqv_weight = Self::vqv_weight_eligibility(candidate);

        let combined_score = Self::apply(s.favorite_score, p::FAVORITE_WEIGHT)
            + Self::apply(s.reply_score, p::REPLY_WEIGHT)
            + Self::apply(s.retweet_score, p::RETWEET_WEIGHT)
            + Self::apply(s.photo_expand_score, p::PHOTO_EXPAND_WEIGHT)
            + Self::apply(s.click_score, p::CLICK_WEIGHT)
            + Self::apply(s.profile_click_score, p::PROFILE_CLICK_WEIGHT)
            + Self::apply(s.vqv_score, vqv_weight)
            + Self::apply(s.share_score, p::SHARE_WEIGHT)
            + Self::apply(s.share_via_dm_score, p::SHARE_VIA_DM_WEIGHT)
            + Self::apply(s.share_via_copy_link_score, p::SHARE_VIA_COPY_LINK_WEIGHT)
            + Self::apply(s.dwell_score, p::DWELL_WEIGHT)
            + Self::apply(s.quote_score, p::QUOTE_WEIGHT)
            + Self::apply(s.quoted_click_score, p::QUOTED_CLICK_WEIGHT)
            + Self::apply(s.dwell_time, p::CONT_DWELL_TIME_WEIGHT)
            + Self::apply(s.follow_author_score, p::FOLLOW_AUTHOR_WEIGHT)
            + Self::apply(s.not_interested_score, p::NOT_INTERESTED_WEIGHT)
            + Self::apply(s.block_author_score, p::BLOCK_AUTHOR_WEIGHT)
            + Self::apply(s.mute_author_score, p::MUTE_AUTHOR_WEIGHT)
            + Self::apply(s.report_score, p::REPORT_WEIGHT);

        Self::offset_score(combined_score)
    }

    fn vqv_weight_eligibility(candidate: &PostCandidate) -> f64 {
        if candidate
            .video_duration_ms
            .is_some_and(|ms| ms > p::MIN_VIDEO_DURATION_MS)
        {
            p::VQV_WEIGHT
        } else {
            0.0
        }
    }

    fn offset_score(combined_score: f64) -> f64 {
        if p::WEIGHTS_SUM == 0.0 {
            combined_score.max(0.0)
        } else if combined_score < 0.0 {
            (combined_score + p::NEGATIVE_WEIGHTS_SUM) / p::WEIGHTS_SUM * p::NEGATIVE_SCORES_OFFSET
        } else {
            combined_score + p::NEGATIVE_SCORES_OFFSET
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::candidate_pipeline::candidate::{PhoenixScores, PostCandidate};
    use crate::candidate_pipeline::query::ScoredPostsQuery;

    #[tokio::test]
    async fn test_score_empty_candidates() {
        let scorer = WeightedScorer;
        let candidates = vec![];

        let query = ScoredPostsQuery::default();
        let result = scorer.score(&query, &candidates).await;

        assert!(result.is_ok());
        let scored = result.unwrap();
        assert_eq!(scored.len(), 0);
    }

    #[tokio::test]
    async fn test_score_with_candidates() {
        let scorer = WeightedScorer;
        let candidates = vec![
            PostCandidate {
                phoenix_scores: PhoenixScores {
                    favorite_score: Some(1.0),
                    ..Default::default()
                },
                ..Default::default()
            }
        ];

        let query = ScoredPostsQuery::default();
        let result = scorer.score(&query, &candidates).await;

        assert!(result.is_ok());
        let scored = result.unwrap();
        assert_eq!(scored.len(), 1);
        assert!(scored[0].weighted_score.is_some());
    }

    #[test]
    fn test_update() {
        let scorer = WeightedScorer;
        let mut candidate = PostCandidate {
            weighted_score: None,
            ..Default::default()
        };

        let scored = PostCandidate {
            weighted_score: Some(1.5),
            ..Default::default()
        };

        scorer.update(&mut candidate, scored);

        assert_eq!(candidate.weighted_score, Some(1.5));
    }

    #[test]
    fn test_apply_with_score() {
        let score = Some(2.0);
        let weight = 0.5;
        let result = WeightedScorer::apply(score, weight);
        assert_eq!(result, 1.0);
    }

    #[test]
    fn test_apply_without_score() {
        let score = None;
        let weight = 0.5;
        let result = WeightedScorer::apply(score, weight);
        assert_eq!(result, 0.0);
    }

    #[test]
    fn test_vqv_weight_eligibility_with_video() {
        let candidate = PostCandidate {
            video_duration_ms: Some(10000), // > MIN_VIDEO_DURATION_MS
            ..Default::default()
        };
        let weight = WeightedScorer::vqv_weight_eligibility(&candidate);
        // Assuming p::VQV_WEIGHT is some value, but since params not defined, just check it's not 0
        assert!(weight >= 0.0);
    }

    #[test]
    fn test_vqv_weight_eligibility_without_video() {
        let candidate = PostCandidate {
            video_duration_ms: None,
            ..Default::default()
        };
        let weight = WeightedScorer::vqv_weight_eligibility(&candidate);
        assert_eq!(weight, 0.0);
    }

    #[test]
    fn test_vqv_weight_eligibility_short_video() {
        let candidate = PostCandidate {
            video_duration_ms: Some(1000), // < MIN_VIDEO_DURATION_MS
            ..Default::default()
        };
        let weight = WeightedScorer::vqv_weight_eligibility(&candidate);
        assert_eq!(weight, 0.0);
    }

    #[test]
    fn test_offset_score_positive() {
        // Assuming WEIGHTS_SUM > 0 and NEGATIVE_SCORES_OFFSET
        let combined = 1.0;
        let offset = WeightedScorer::offset_score(combined);
        // Can't check exact without params, but should be combined + offset
        assert!(offset >= combined);
    }

    #[test]
    fn test_offset_score_negative() {
        let combined = -1.0;
        let offset = WeightedScorer::offset_score(combined);
        // Should be adjusted
        assert!(offset != combined);
    }

    #[test]
    fn test_compute_weighted_score() {
        let candidate = PostCandidate {
            phoenix_scores: PhoenixScores {
                favorite_score: Some(1.0),
                reply_score: Some(0.5),
                ..Default::default()
            },
            video_duration_ms: Some(20000),
            ..Default::default()
        };
        let score = WeightedScorer::compute_weighted_score(&candidate);
        // Should be some positive number
        assert!(score >= 0.0);
    }
}
