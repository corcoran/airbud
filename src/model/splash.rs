use crate::model::Model;

impl Model {
    /// How far the splash has moved (see `logic::splash::progress`). `None` when
    /// there is no splash or it has gone.
    pub fn splash_progress(&self) -> Option<f64> {
        crate::logic::splash::progress(self.now - self.ui.splash?)
    }

    /// Ends the splash once it has slid away, or when a dialog or a program
    /// needs the screen.
    pub fn tick_splash(&mut self) {
        if self.splash_progress().is_none()
            || self.ui.dialog.is_some()
            || !self.ui.terminal_requests.is_empty()
        {
            self.ui.splash = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::logic::splash::{HOLD, SCROLL};
    use crate::logic::zone::Tz;
    use crate::model::{Dialog, Model};

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        Model::from_config(&Config::from_yaml(yaml, &|_| None).unwrap(), Tz::UTC)
    }

    #[test]
    fn tick_ends_the_splash_after_hold_and_scroll() {
        let mut m = model();
        m.ui.splash = Some(m.now - (HOLD + SCROLL / 2));
        m.tick();
        assert!(m.ui.splash.is_some());
        assert_eq!(m.splash_progress(), Some(0.5));
        m.ui.splash = Some(m.now - (HOLD + SCROLL));
        m.tick();
        assert_eq!(m.ui.splash, None);
    }

    #[test]
    fn tick_ends_the_splash_when_a_dialog_opens() {
        let mut m = model();
        m.ui.splash = Some(m.now);
        m.ui.dialog = Some(Dialog::Text {
            title: "t".into(),
            lines: vec![],
            scroll: 0,
        });
        m.tick();
        assert_eq!(m.ui.splash, None);
    }
}
