pub mod app;
pub mod render;
pub mod tile_metrics;

use std::{
    io::{self, stdout},
    path::Path,
};

use crossterm::{
    ExecutableCommand,
    event::{self, Event},
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::prelude::*;

struct TerminalGuard {
    alt_screen: bool,
    restored: bool,
}

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut guard = Self { alt_screen: false, restored: false };
        stdout().execute(EnterAlternateScreen)?;
        guard.alt_screen = true;
        Ok(guard)
    }

    fn restore(mut self) -> io::Result<()> {
        self.restored = true;
        let leave_res = if self.alt_screen {
            stdout().execute(LeaveAlternateScreen).map(|_| ())
        } else {
            Ok(())
        };
        let raw_res = disable_raw_mode();
        leave_res.and(raw_res)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if self.restored {
            return;
        }
        if self.alt_screen {
            let _ = stdout().execute(LeaveAlternateScreen);
        }
        let _ = disable_raw_mode();
    }
}

pub fn run(base_dir: &Path, app_filter: Option<&str>) -> Result<(), Box<dyn std::error::Error>> {
    let guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
    let mut app = app::App::new(base_dir, app_filter);

    loop {
        terminal.draw(|frame| render::render(frame, &mut app))?;

        if event::poll(std::time::Duration::from_millis(250))? &&
            let Event::Key(key) = event::read()? &&
            app.handle_key(key)
        {
            break;
        }
        app.tick();
    }

    guard.restore()?;
    Ok(())
}
