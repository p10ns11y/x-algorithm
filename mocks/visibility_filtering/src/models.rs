#[derive(Debug, Clone)]
pub enum Action {
    Drop(String),
    Allow,
}

#[derive(Debug, Clone)]
pub struct SafetyResult {
    pub action: Action,
}

#[derive(Debug, Clone)]
pub enum FilteredReason {
    SafetyResult(SafetyResult),
    Other(String),
}
