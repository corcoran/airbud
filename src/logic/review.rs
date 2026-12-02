/// One line of a save review. `Change` is a one-line field: `old` is `None`
/// for an add and for a value that is never shown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewLine {
    Key(String),
    Label(&'static str),
    Old(String),
    New(String),
    Change {
        label: &'static str,
        old: Option<String>,
        new: String,
    },
    Note(String),
}
