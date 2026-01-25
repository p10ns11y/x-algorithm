// Mock metrics definitions for thunder

use lazy_static::lazy_static;

#[derive(Debug, Clone)]
pub struct Timer {
    _name: String,
}

impl Timer {
    pub fn new(_counter: Counter) -> Self {
        Self {
            _name: "timer".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Counter {
    _name: String,
}

impl Counter {
    pub fn new(_name: &str) -> Self {
        Self {
            _name: _name.to_string(),
        }
    }

    pub fn inc(&self) {}
    pub fn inc_by(&self, _value: u64) {}
    pub fn dec(&self) {}
    pub fn observe(&self, _value: f64) {}
    pub fn set(&self, _value: f64) {}
}

#[derive(Debug, Clone)]
pub struct Gauge {
    _name: String,
}

impl Gauge {
    pub fn new(_name: &str) -> Self {
        Self {
            _name: _name.to_string(),
        }
    }

    pub fn set(&self, _value: f64) {}
    pub fn inc(&self) {}
    pub fn dec(&self) {}
}

#[derive(Debug, Clone)]
pub struct Histogram {
    _name: String,
}

impl Histogram {
    pub fn new(_name: &str) -> Self {
        Self {
            _name: _name.to_string(),
        }
    }

    pub fn observe(&self, _value: f64) {}
    pub fn with_label_values(&self, _labels: &[&str]) -> &Self {
        self
    }
}

#[derive(Debug, Clone)]
pub struct CounterVec {
    _name: String,
}

impl CounterVec {
    pub fn new(_name: &str) -> Self {
        Self {
            _name: _name.to_string(),
        }
    }

    pub fn with_label_values(&self, _labels: &[&str]) -> Counter {
        Counter::new("labeled_counter")
    }
}

#[derive(Debug, Clone)]
pub struct GaugeVec {
    _name: String,
}

impl GaugeVec {
    pub fn new(_name: &str) -> Self {
        Self {
            _name: _name.to_string(),
        }
    }

    pub fn with_label_values(&self, _labels: &[&str]) -> Gauge {
        Gauge::new("labeled_gauge")
    }
}

#[derive(Debug, Clone)]
pub struct HistogramVec {
    _name: String,
}

impl HistogramVec {
    pub fn new(_name: &str) -> Self {
        Self {
            _name: _name.to_string(),
        }
    }

    pub fn with_label_values(&self, _labels: &[&str]) -> Histogram {
        Histogram::new("labeled_histogram")
    }
}

lazy_static! {
    pub static ref POST_STORE_DELETED_POSTS: Counter = Counter::new("post_store_deleted_posts");
    pub static ref POST_STORE_DELETED_POSTS_FILTERED: Counter = Counter::new("post_store_deleted_posts_filtered");
    pub static ref POST_STORE_ENTITY_COUNT: CounterVec = CounterVec::new("post_store_entity_count");
    pub static ref POST_STORE_POSTS_RETURNED: Counter = Counter::new("post_store_posts_returned");
    pub static ref POST_STORE_POSTS_RETURNED_RATIO: Counter = Counter::new("post_store_posts_returned_ratio");
    pub static ref POST_STORE_REQUEST_TIMEOUTS: Counter = Counter::new("post_store_request_timeouts");
    pub static ref POST_STORE_REQUESTS: Counter = Counter::new("post_store_requests");
    pub static ref POST_STORE_TOTAL_POSTS: Counter = Counter::new("post_store_total_posts");
    pub static ref POST_STORE_USER_COUNT: Counter = Counter::new("post_store_user_count");

    pub static ref GET_IN_NETWORK_POSTS_COUNT: Counter = Counter::new("get_in_network_posts_count");
    pub static ref GET_IN_NETWORK_POSTS_DURATION: Counter = Counter::new("get_in_network_posts_duration");
    pub static ref GET_IN_NETWORK_POSTS_DURATION_WITHOUT_STRATO: Counter = Counter::new("get_in_network_posts_duration_without_strato");
    pub static ref GET_IN_NETWORK_POSTS_EXCLUDED_SIZE: Counter = Counter::new("get_in_network_posts_excluded_size");
    pub static ref GET_IN_NETWORK_POSTS_FOLLOWING_SIZE: Counter = Counter::new("get_in_network_posts_following_size");
    pub static ref GET_IN_NETWORK_POSTS_FOUND_FRESHNESS_SECONDS: HistogramVec = HistogramVec::new("get_in_network_posts_found_freshness_seconds");
    pub static ref GET_IN_NETWORK_POSTS_FOUND_POSTS_PER_AUTHOR: HistogramVec = HistogramVec::new("get_in_network_posts_found_posts_per_author");
    pub static ref GET_IN_NETWORK_POSTS_FOUND_REPLY_RATIO: HistogramVec = HistogramVec::new("get_in_network_posts_found_reply_ratio");
    pub static ref GET_IN_NETWORK_POSTS_FOUND_TIME_RANGE_SECONDS: HistogramVec = HistogramVec::new("get_in_network_posts_found_time_range_seconds");
    pub static ref GET_IN_NETWORK_POSTS_FOUND_UNIQUE_AUTHORS: HistogramVec = HistogramVec::new("get_in_network_posts_found_unique_authors");
    pub static ref GET_IN_NETWORK_POSTS_MAX_RESULTS: Counter = Counter::new("get_in_network_posts_max_results");
    pub static ref IN_FLIGHT_REQUESTS: Counter = Counter::new("in_flight_requests");
    pub static ref REJECTED_REQUESTS: Counter = Counter::new("rejected_requests");

    pub static ref KAFKA_PARTITION_LAG: GaugeVec = GaugeVec::new("kafka_partition_lag");
    pub static ref KAFKA_POLL_ERRORS: Counter = Counter::new("kafka_poll_errors");
    pub static ref BATCH_PROCESSING_TIME: Counter = Counter::new("batch_processing_time");
    pub static ref KAFKA_MESSAGES_FAILED_PARSE: Counter = Counter::new("kafka_messages_failed_parse");
}
