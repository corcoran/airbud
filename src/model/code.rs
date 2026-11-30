use std::cell::Cell;
use std::path::PathBuf;

use crate::logic::highlight::LineRanges;
use crate::logic::imports::Comparison;
use crate::logic::paths::SourceMap;

/// The source the code screen shows. Only meaningful while `Screen::Code` is open.
#[derive(Debug, Clone)]
pub struct CodeState {
    /// The deployed source, cleaned for drawing.
    pub lines: Vec<String>,
    /// Highlighted char ranges per line of `lines`. Empty for files that are
    /// not Python, and until the colors are worked out.
    pub highlights: Vec<LineRanges>,
    /// Lines waiting to be highlighted off the UI thread.
    pub to_highlight: Option<Vec<String>>,
    pub loaded: bool,
    /// Why the load failed.
    pub error: Option<String>,
    pub comparison: Comparison,
    /// The DAG's path on Airflow's machine.
    pub fileloc: String,
    /// How remote paths map to the user's checkout. `None` when the instance has no `source`.
    pub source_map: Option<SourceMap>,
    /// The local DAG file, when it maps and exists.
    pub local_dag: Option<PathBuf>,
    /// Local modules the DAG imports, sorted.
    pub imports: Vec<PathBuf>,
    /// The folder the imports are shown relative to.
    pub dags_root: Option<PathBuf>,
    /// Rows the last frame showed, for the page keys.
    pub height: Cell<usize>,
}

impl Default for CodeState {
    fn default() -> Self {
        CodeState {
            lines: Vec::new(),
            highlights: Vec::new(),
            to_highlight: None,
            loaded: false,
            error: None,
            comparison: Comparison::NoLocal,
            fileloc: String::new(),
            source_map: None,
            local_dag: None,
            imports: Vec::new(),
            dags_root: None,
            height: Cell::new(0),
        }
    }
}

impl CodeState {
    pub fn new(fileloc: String, source_map: Option<SourceMap>) -> Self {
        CodeState {
            fileloc,
            source_map,
            ..CodeState::default()
        }
    }
}
