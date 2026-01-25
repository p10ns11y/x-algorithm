// Mock implementation of xai_recsys_proto for open source release
// This replaces the internal Twitter/X proto definitions

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UserActionSequence {
    pub actions: Vec<UserAction>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UserAction {
    pub action_type: String,
    pub timestamp_ms: i64,
    pub tweet_id: Option<u64>,
    pub target_user_id: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TweetInfo {
    pub tweet_id: u64,
    pub author_id: i64,
    pub text: String,
    pub created_at_ms: i64,
    pub language: String,
    pub hashtags: Vec<String>,
    pub urls: Vec<String>,
    pub media_types: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PredictNextActionsResponse {
    pub distribution_sets: Vec<DistributionSet>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DistributionSet {
    pub candidate_distributions: Vec<CandidateDistribution>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CandidateDistribution {
    pub candidate: Option<TweetCandidate>,
    pub top_log_probs: Vec<f32>,
    pub continuous_actions_values: Vec<f32>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TweetCandidate {
    pub tweet_id: u64,
    pub author_id: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(usize)]
pub enum ActionName {
    ServerTweetFav = 0,
    ServerTweetReply = 1,
    ServerTweetRetweet = 2,
    ClientTweetPhotoExpand = 3,
    ClientTweetClick = 4,
    ClientTweetClickProfile = 5,
    ClientTweetVideoQualityView = 6,
    ClientTweetShare = 7,
    ClientTweetClickSendViaDirectMessage = 8,
    ClientTweetShareViaCopyLink = 9,
    ClientTweetRecapDwelled = 10,
    ServerTweetQuote = 11,
    ClientQuotedTweetClick = 12,
    ClientTweetFollowAuthor = 13,
    ClientTweetNotInterestedIn = 14,
    ClientTweetBlockAuthor = 15,
    ClientTweetMuteAuthor = 16,
    ClientTweetReport = 17,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(usize)]
pub enum ContinuousActionName {
    DwellTime = 0,
}
