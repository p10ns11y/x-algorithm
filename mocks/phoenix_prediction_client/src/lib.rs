use async_trait::async_trait;
use std::sync::Arc;

// Mock protobuf types - in real implementation these would be generated
#[derive(Clone, Debug, Default)]
pub struct TweetInfo {
    pub tweet_id: u64,
    pub author_id: u64,
}

#[derive(Clone, Debug, Default)]
pub struct UserActionSequence {
    // Mock - would contain user engagement history
}

#[derive(Clone, Debug, Default)]
pub struct PredictNextActionsResponse {
    pub distribution_sets: Vec<DistributionSet>,
}

#[derive(Clone, Debug, Default)]
pub struct DistributionSet {
    pub candidate_distributions: Vec<CandidateDistribution>,
}

#[derive(Clone, Debug, Default)]
pub struct CandidateDistribution {
    pub candidate: Option<TweetInfo>,
    pub top_log_probs: Vec<f32>,
    pub continuous_actions_values: Vec<f32>,
}

#[async_trait]
pub trait PhoenixPredictionClient: Send + Sync {
    async fn predict(
        &self,
        user_id: u64,
        sequence: UserActionSequence,
        tweet_infos: Vec<TweetInfo>,
    ) -> Result<PredictNextActionsResponse, String>;
}

pub struct ProdPhoenixPredictionClient;

impl ProdPhoenixPredictionClient {
    pub async fn new() -> Result<Self, String> {
        Ok(ProdPhoenixPredictionClient)
    }
}

#[async_trait]
impl PhoenixPredictionClient for ProdPhoenixPredictionClient {
    async fn predict(
        &self,
        _user_id: u64,
        _sequence: UserActionSequence,
        tweet_infos: Vec<TweetInfo>,
    ) -> Result<PredictNextActionsResponse, String> {
        // Mock implementation - return random predictions
        let mut candidate_distributions = Vec::new();

        for tweet_info in tweet_infos {
            let candidate_distribution = CandidateDistribution {
                candidate: Some(tweet_info),
                top_log_probs: vec![-0.5, -0.7, -0.8, -1.0, -1.2], // Mock log probabilities
                continuous_actions_values: vec![5.0], // Mock dwell time
            };
            candidate_distributions.push(candidate_distribution);
        }

        let distribution_set = DistributionSet {
            candidate_distributions,
        };

        let response = PredictNextActionsResponse {
            distribution_sets: vec![distribution_set],
        };

        Ok(response)
    }
}
