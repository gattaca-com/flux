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

struct TerminalGuard<L, D>
where
    L: FnMut() -> io::Result<()>,
    D: FnMut() -> io::Result<()>,
{
    alt_screen: bool,
    restored: bool,
    leave_alt: L,
    disable_raw: D,
}

impl<L, D> TerminalGuard<L, D>
where
    L: FnMut() -> io::Result<()>,
    D: FnMut() -> io::Result<()>,
{
    fn enter(
        enable_raw: impl FnOnce() -> io::Result<()>,
        enter_alt: impl FnOnce() -> io::Result<()>,
        leave_alt: L,
        disable_raw: D,
    ) -> io::Result<Self> {
        enable_raw()?;
        let mut guard = Self { alt_screen: false, restored: false, leave_alt, disable_raw };
        enter_alt()?;
        guard.alt_screen = true;
        Ok(guard)
    }

    fn restore(mut self) -> io::Result<()> {
        self.restored = true;
        let leave_res = if self.alt_screen { (self.leave_alt)() } else { Ok(()) };
        let raw_res = (self.disable_raw)();
        leave_res.and(raw_res)
    }
}

impl<L, D> Drop for TerminalGuard<L, D>
where
    L: FnMut() -> io::Result<()>,
    D: FnMut() -> io::Result<()>,
{
    fn drop(&mut self) {
        if self.restored {
            return;
        }
        if self.alt_screen {
            let _ = (self.leave_alt)();
        }
        let _ = (self.disable_raw)();
    }
}

fn run_with_guard<E, L, D>(
    enter_raw: impl FnOnce() -> io::Result<()>,
    enter_alt: impl FnOnce() -> io::Result<()>,
    leave_alt: L,
    disable_raw: D,
    body: impl FnOnce() -> Result<(), E>,
) -> Result<(), E>
where
    E: From<io::Error>,
    L: FnMut() -> io::Result<()>,
    D: FnMut() -> io::Result<()>,
{
    let guard = TerminalGuard::enter(enter_raw, enter_alt, leave_alt, disable_raw)?;
    let result = body();
    match result {
        Ok(()) => {
            guard.restore()?;
            Ok(())
        }
        Err(err) => {
            drop(guard);
            Err(err)
        }
    }
}

pub fn run(base_dir: &Path, app_filter: Option<&str>) -> Result<(), Box<dyn std::error::Error>> {
    run_with_guard(
        enable_raw_mode,
        || stdout().execute(EnterAlternateScreen).map(|_| ()),
        || stdout().execute(LeaveAlternateScreen).map(|_| ()),
        disable_raw_mode,
        || {
            let mut terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
            let mut app = app::App::new(base_dir, app_filter);

            loop {
                terminal.draw(|frame| render::render(frame, &mut app))?;

                // crossterm::event::poll requires std::time::Duration.
                if event::poll(std::time::Duration::from_millis(250))? &&
                    let Event::Key(key) = event::read()? &&
                    app.handle_key(key)
                {
                    break;
                }
                app.tick();
            }
            Ok(())
        },
    )
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    #[test]
    fn restores_terminal_on_body_error_and_preserves_original_error() {
        let log = RefCell::new(Vec::new());
        let err = run_with_guard(
            || {
                log.borrow_mut().push("enable_raw");
                Ok(())
            },
            || {
                log.borrow_mut().push("enter_alt");
                Ok(())
            },
            || {
                log.borrow_mut().push("leave_alt");
                Err(io::Error::other("cleanup error"))
            },
            || {
                log.borrow_mut().push("disable_raw");
                Ok(())
            },
            || Err::<(), io::Error>(io::Error::other("draw failed")),
        )
        .unwrap_err();

        assert_eq!(err.to_string(), "draw failed");
        assert_eq!(*log.borrow(), vec!["enable_raw", "enter_alt", "leave_alt", "disable_raw"]);
    }

    #[test]
    fn disables_raw_mode_if_enter_alternate_screen_fails() {
        let log = RefCell::new(Vec::new());
        let err = run_with_guard(
            || {
                log.borrow_mut().push("enable_raw");
                Ok(())
            },
            || {
                log.borrow_mut().push("enter_alt_fail");
                Err(io::Error::other("alt screen failed"))
            },
            || {
                log.borrow_mut().push("leave_alt");
                Ok(())
            },
            || {
                log.borrow_mut().push("disable_raw");
                Ok(())
            },
            || Ok::<(), io::Error>(()),
        )
        .unwrap_err();

        assert_eq!(err.to_string(), "alt screen failed");
        assert_eq!(*log.borrow(), vec!["enable_raw", "enter_alt_fail", "disable_raw"]);
    }

    #[test]
    fn restores_terminal_on_panic() {
        let log = RefCell::new(Vec::new());
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = run_with_guard(
                || {
                    log.borrow_mut().push("enable_raw");
                    Ok(())
                },
                || {
                    log.borrow_mut().push("enter_alt");
                    Ok(())
                },
                || {
                    log.borrow_mut().push("leave_alt");
                    Ok(())
                },
                || {
                    log.borrow_mut().push("disable_raw");
                    Ok(())
                },
                || -> Result<(), io::Error> { panic!("boom") },
            );
        }));

        assert!(res.is_err());
        assert_eq!(*log.borrow(), vec!["enable_raw", "enter_alt", "leave_alt", "disable_raw"]);
    }
}
