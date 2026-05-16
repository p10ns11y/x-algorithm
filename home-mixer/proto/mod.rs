/// Placeholder module for xai_recsys_proto (since the real crate is not available)

// Basic structs
#[derive(Clone, Debug, PartialEq, Default)]
pub struct UserAction {
    pub action: String,
    pub timestamp: i64,
    pub post_id: String,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct UserActionSequence {
    pub actions: Vec<UserAction>,
    pub timestamp: i64,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct TweetInfo {
    pub tweet_id: u64,
    pub author_id: i64,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct TopKCandidates {
    pub candidates: Vec<ScoredCandidate>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct ScoredCandidate {
    pub candidate: Option<TweetInfo>,
    pub score: f64,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct TopKCandidatesResponse {
    pub top_k_candidates: Vec<TopKCandidates>,
}

// Phoenix prediction types
#[derive(Clone, Debug, PartialEq, Default)]
pub struct PredictNextActionsResponse {
    pub distribution_sets: Vec<DistributionSet>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct DistributionSet {
    pub candidate_distributions: Vec<CandidateDistribution>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct CandidateDistribution {
    pub candidate: Option<TweetInfo>,
    pub top_log_probs: Vec<f32>,
    pub continuous_actions_values: Vec<f32>,
}

// Enums
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuousActionName {
    DwellTime = 0,
}

// Additional types needed
#[derive(Clone, Debug, PartialEq, Default)]
pub struct AggregatedUserActionList(pub Vec<UserAction>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaskType {
    None = 0,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct Mask {
    pub mask_type: i32,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct UserActionSequenceDataContainer {
    pub sequence: Option<UserActionSequence>,
}
