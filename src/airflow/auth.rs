use std::sync::Arc;

pub use super::mwaa::MwaaSession;

#[derive(Clone)]
pub enum Auth {
    Basic { username: String, password: String },
    Mwaa(Arc<MwaaSession>),
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Auth::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &"***")
                .finish(),
            Auth::Mwaa(s) => f.debug_tuple("Mwaa").field(s).finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_hides_the_password() {
        let a = Auth::Basic {
            username: "admin".into(),
            password: "hunter2".into(),
        };
        let shown = format!("{a:?}");
        assert!(!shown.contains("hunter2"));
        assert!(shown.contains("admin"));
        assert!(shown.contains("***"));
    }
}
