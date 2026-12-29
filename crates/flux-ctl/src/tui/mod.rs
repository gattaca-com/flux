pub mod app;
pub mod render;
pub mod tile_metrics;

use std::path::Path;

use crossterm::event::{self, Event};
use ratatui::DefaultTerminal;

pub fn run(base_dir: &Path, app_filter: Option<&str>) -> Result<(), Box<dyn std::error::Error>> {
    // `try_init` also installs a panic hook that restores the terminal first.
    let mut terminal = ratatui::try_init().inspect_err(|_| ratatui::restore())?;
    let res = event_loop(&mut terminal, base_dir, app_filter);
    ratatui::restore();
    res
}

fn event_loop(
    terminal: &mut DefaultTerminal,
    base_dir: &Path,
    app_filter: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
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

    Ok(())
}
