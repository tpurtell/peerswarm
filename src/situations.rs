//! Known situations on a coordinator's screen. PLACEHOLDER (#161): it never offers an option.
//! The #153 branch has the real file, with these types, and replaces this one.

/// One whole visible screen, as plain text: no joined lines, no scrollback. Trailing spaces are
/// removed and blank rows are kept. Never log, save or debug-print it.
pub struct Screen {
    pub rows: Vec<String>,
    pub cols: u16,
    pub height: u16,
    pub cursor_x: u16,
    pub cursor_y: u16,
    pub copy_mode: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StepKey {
    Up,
    Down,
    Enter,
    Escape,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StepAction {
    Key(StepKey),
    /// Only through `tmux::close_agy_usage_screen`. Rows count from 0, like `Screen::rows`.
    CloseAgyUsage { heading: usize, keys: usize, prompt: usize },
}

pub struct Step {
    pub action: StepAction,
}

impl Step {
    /// Is this the screen expected after the step?
    pub fn matches(&self, _after: &Screen) -> bool {
        false
    }
}

pub struct KnownOption {
    pub id: String,
    pub label: String,
    pub steps: Vec<Step>,
}

pub fn known_options(_peer: &str, _cli: &str, _screen: &Screen) -> Vec<KnownOption> {
    Vec::new()
}
