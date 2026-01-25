// Stub parameters for open source release
// Original values excluded for security reasons

pub const THUNDER_MAX_RESULTS: i32 = 100;
pub const PHOENIX_MAX_RESULTS: usize = 100;

pub const FAVORITE_WEIGHT: f64 = 1.0;
pub const REPLY_WEIGHT: f64 = 1.0;
pub const RETWEET_WEIGHT: f64 = 1.0;
pub const PHOTO_EXPAND_WEIGHT: f64 = 1.0;
pub const CLICK_WEIGHT: f64 = 1.0;
pub const PROFILE_CLICK_WEIGHT: f64 = 1.0;
pub const SHARE_WEIGHT: f64 = 1.0;
pub const SHARE_VIA_DM_WEIGHT: f64 = 1.0;
pub const SHARE_VIA_COPY_LINK_WEIGHT: f64 = 1.0;
pub const DWELL_WEIGHT: f64 = 1.0;
pub const QUOTE_WEIGHT: f64 = 1.0;
pub const QUOTED_CLICK_WEIGHT: f64 = 1.0;
pub const CONT_DWELL_TIME_WEIGHT: f64 = 1.0;
pub const FOLLOW_AUTHOR_WEIGHT: f64 = 1.0;
pub const NOT_INTERESTED_WEIGHT: f64 = 1.0;
pub const BLOCK_AUTHOR_WEIGHT: f64 = 1.0;
pub const MUTE_AUTHOR_WEIGHT: f64 = 1.0;
pub const REPORT_WEIGHT: f64 = 1.0;
pub const VQV_WEIGHT: f64 = 1.0;
pub const WEIGHTS_SUM: f64 = 20.0;
pub const NEGATIVE_WEIGHTS_SUM: f64 = 5.0;
pub const NEGATIVE_SCORES_OFFSET: f64 = 0.5;
pub const MIN_VIDEO_DURATION_MS: u32 = 1000;

pub const OON_WEIGHT_FACTOR: f64 = 0.8;

pub const AUTHOR_DIVERSITY_DECAY: f64 = 0.9;
pub const AUTHOR_DIVERSITY_FLOOR: f64 = 0.1;

pub const UAS_WINDOW_TIME_MS: i64 = 86400000; // 24 hours
pub const UAS_MAX_SEQUENCE_LENGTH: usize = 100;

pub const RESULT_SIZE: usize = 100;
pub const TOP_K_CANDIDATES_TO_SELECT: usize = 50;
pub const MAX_POST_AGE: u64 = 86400; // 24 hours in seconds
