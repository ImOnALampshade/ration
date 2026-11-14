//! Rendering (DESIGN.md §6): header gauges, the job table, the detail view.
//! Pure: draws an [`App`] into a [`Frame`], no I/O, so it can be tested with
//! `ratatui::backend::TestBackend`.

use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Clear, LineGauge, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap};
use ratatui::Frame;

use ration_proto::{JobInfo, JobState};

use super::app::{App, LimitsForm, Mode, Tab, LIMIT_LABELS};
use super::fmt;

const OK: Color = Color::Green;
const WARN: Color = Color::Yellow;
const BAD: Color = Color::Red;
const DIM: Color = Color::DarkGray;

/// Draw the whole UI.
pub fn draw(frame: &mut Frame, app: &App) {
    let area = frame.area();
    let [header, body, footer] = Layout::vertical([Constraint::Length(6), Constraint::Min(3), Constraint::Length(1)]).areas(area);
    draw_header(frame, header, app);
    match app.detail {
        Some(id) => draw_detail(frame, body, app, id),
        None => draw_main(frame, body, app),
    }
    draw_footer(frame, footer, app);
    match &app.mode {
        Mode::ConfirmKill(id) => draw_confirm_kill(frame, area, app, *id),
        Mode::Limits(form) => draw_limits(frame, area, form),
        Mode::PersistPrompt(props) => {
            let text: Vec<Line> = std::iter::once(Line::from("Applied until reboot:"))
                .chain(props.iter().map(|p| Line::from(format!("  {}", p.to_assignment()))))
                .chain([Line::from(""), Line::from("Save to the drop-in so it survives reboot?  [y/N]")])
                .collect();
            popup(frame, area, " Make permanent? ", text, 64);
        }
        _ => {}
    }
}

fn ratio_color(r: f64) -> Color {
    if r >= 1.0 {
        BAD
    } else if r >= 0.8 {
        WARN
    } else {
        OK
    }
}

fn gauge<'a>(label: String, ratio: f64) -> LineGauge<'a> {
    let r = if ratio.is_finite() { ratio.clamp(0.0, 1.0) } else { 0.0 };
    LineGauge::default()
        .label(label)
        .ratio(r)
        .filled_style(Style::default().fg(ratio_color(ratio)))
        .unfilled_style(Style::default().fg(DIM))
}

fn draw_header(frame: &mut Frame, area: Rect, app: &App) {
    let mut title = vec![Span::styled(format!(" ration · {} ", app.slice_name), Style::default().add_modifier(Modifier::BOLD))];
    if app.daemon_online {
        title.push(Span::styled("daemon online ", Style::default().fg(OK)));
    } else {
        title.push(Span::styled(" daemon offline ", Style::default().fg(Color::Black).bg(WARN)));
        title.push(Span::raw(" "));
    }
    if app.slice_frozen() {
        title.push(Span::styled(" PAUSED ", Style::default().fg(Color::Black).bg(WARN)));
    }
    let block = Block::default().borders(Borders::ALL).title(Line::from(title));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let rows = Layout::vertical([Constraint::Length(1); 4]).split(inner);

    let st = app.slice.as_ref();
    // Memory: current vs High (or Max when there is no High).
    match st {
        Some(s) => {
            let denom = s.memory_high.or(s.memory_max);
            let ratio = denom.map(|d| s.memory_current as f64 / d.max(1) as f64).unwrap_or(0.0);
            let label = format!(
                "mem   {:>6} / high {} / max {}",
                fmt::bytes(s.memory_current),
                fmt::limit(s.memory_high),
                fmt::limit(s.memory_max)
            );
            frame.render_widget(gauge(label, ratio), rows[0]);
        }
        None => frame.render_widget(gauge("mem   n/a".into(), 0.0), rows[0]),
    }
    // CPU: usage in cores vs quota.
    let cores = app.slice_cpu_pct / 100.0;
    match app.quota_cores {
        Some(q) if q > 0.0 => frame.render_widget(
            gauge(format!("cpu   {cores:>5.1} / quota {q:.0} cores ({:.0}%)", app.slice_cpu_pct), cores / q),
            rows[1],
        ),
        _ => frame.render_widget(gauge(format!("cpu   {cores:>5.1} cores / no quota"), 0.0), rows[1]),
    }
    // Tasks.
    match st {
        Some(s) => {
            let ratio = s.pids_max.map(|m| s.pids_current as f64 / m.max(1) as f64).unwrap_or(0.0);
            let max = s.pids_max.map(|m| m.to_string()).unwrap_or_else(|| "inf".into());
            frame.render_widget(gauge(format!("tasks {:>6} / TasksMax {max}", s.pids_current), ratio), rows[2]);
        }
        None => frame.render_widget(gauge("tasks n/a".into(), 0.0), rows[2]),
    }
    // PSI and counts.
    let psi = |v: Option<f64>| v.map(|p| format!("{p:.1}%")).unwrap_or_else(|| "-".into());
    let max_jobs = app.status.as_ref().map(|s| format!("/{}", s.max_jobs)).unwrap_or_default();
    let line = Line::from(vec![
        Span::raw(format!(
            "psi mem {}  cpu {}   ",
            psi(st.and_then(|s| s.memory_pressure_some_avg10)),
            psi(st.and_then(|s| s.cpu_pressure_some_avg10))
        )),
        Span::styled(format!("running {}{max_jobs}", app.tab_jobs(Tab::Running).len()), Style::default().fg(OK)),
        Span::raw("  "),
        Span::styled(format!("queued {}", app.queue.len()), Style::default().fg(Color::Cyan)),
        Span::raw("  "),
        Span::styled(format!("services {}", app.tab_jobs(Tab::Services).len()), Style::default().fg(Color::Magenta)),
    ]);
    frame.render_widget(Paragraph::new(line), rows[3]);
}

fn state_style(s: JobState) -> Style {
    Style::default().fg(match s {
        JobState::Running => OK,
        JobState::Paused => WARN,
        JobState::Queued => Color::Cyan,
        JobState::Killed => BAD,
        JobState::Finished => Color::Gray,
        JobState::Cancelled | JobState::Registered => DIM,
    })
}

fn state_name(s: JobState) -> &'static str {
    match s {
        JobState::Registered => "reg",
        JobState::Queued => "queued",
        JobState::Running => "running",
        JobState::Paused => "paused",
        JobState::Finished => "done",
        JobState::Killed => "killed",
        JobState::Cancelled => "cancel",
    }
}

fn waited(app: &App, j: &JobInfo) -> String {
    match (j.queued_at, j.started_at) {
        (Some(q), Some(s)) => fmt::duration_ms(s.saturating_sub(q)),
        (Some(q), None) if j.state == JobState::Queued => fmt::duration_ms(app.now_ms.saturating_sub(q)),
        _ => "-".into(),
    }
}

fn runtime(app: &App, j: &JobInfo) -> String {
    match (j.started_at, j.finished_at) {
        (Some(s), Some(f)) => fmt::duration_ms(f.saturating_sub(s)),
        (Some(s), None) if !j.state.is_terminal() => fmt::duration_ms(app.now_ms.saturating_sub(s)),
        _ => "-".into(),
    }
}

fn draw_main(frame: &mut Frame, area: Rect, app: &App) {
    let [tabs_area, table_area] = Layout::vertical([Constraint::Length(1), Constraint::Min(1)]).areas(area);
    let titles: Vec<Line> = Tab::ALL
        .iter()
        .map(|t| {
            let n = app.tab_jobs(*t).len();
            Line::from(format!(" {} ({n}) ", t.title()))
        })
        .collect();
    let tabs = Tabs::new(titles)
        .select(app.tab.index())
        .highlight_style(Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD))
        .divider("│");
    frame.render_widget(tabs, tabs_area);

    let rows_data = app.rows();
    let width = table_area.width;
    // (header, width, minimum terminal width to show it)
    let cols: [(&str, Constraint, u16); 12] = [
        ("id", Constraint::Length(5), 0),
        ("lane", Constraint::Length(7), 0),
        ("state", Constraint::Length(8), 0),
        ("project", Constraint::Length(14), 90),
        ("session", Constraint::Length(9), 120),
        ("agent", Constraint::Length(10), 120),
        ("command", Constraint::Min(16), 0),
        ("waited", Constraint::Length(7), 0),
        ("runtime", Constraint::Length(8), 0),
        ("cpu%", Constraint::Length(6), 0),
        ("mem", Constraint::Length(7), 0),
        ("pids", Constraint::Length(5), 0),
    ];
    let keep: Vec<bool> = cols.iter().map(|c| width >= c.2).collect();
    let pick = |cells: Vec<Cell<'static>>| -> Vec<Cell<'static>> {
        cells.into_iter().zip(&keep).filter(|(_, k)| **k).map(|(c, _)| c).collect()
    };

    let header = Row::new(pick(cols.iter().map(|c| Cell::from(c.0)).collect()))
        .style(Style::default().fg(DIM).add_modifier(Modifier::BOLD));
    // Command column width = whatever the fixed columns leave over.
    let fixed: u16 = cols.iter().zip(&keep).filter(|(c, k)| **k && c.0 != "command").map(|(c, _)| match c.1 {
        Constraint::Length(n) => n + 1,
        _ => 0,
    }).sum();
    let cmd_w = width.saturating_sub(fixed + 2).max(16) as usize;

    let body: Vec<Row> = rows_data
        .iter()
        .map(|j| {
            let live = app.live.get(&j.id);
            let running = !j.state.is_terminal() && j.state != JobState::Queued;
            let cpu = live.filter(|_| running).map(|l| format!("{:.0}", l.cpu_pct)).unwrap_or_else(|| "-".into());
            let mem = live.filter(|_| running).map(|l| fmt::bytes(l.mem)).unwrap_or_else(|| "-".into());
            let pids = live.filter(|_| running).map(|l| l.pids.to_string()).unwrap_or_else(|| "-".into());
            let mut cmd = j.command.clone().unwrap_or_else(|| {
                if app.daemon_online { "?".into() } else { "(daemon offline)".into() }
            });
            if j.limits.oom_killed() {
                cmd = format!("[OOM] {cmd}");
            }
            let cells = vec![
                Cell::from(j.id.to_string()),
                Cell::from(j.lane.as_str()),
                if j.lingering && j.state == JobState::Running {
                    // Shell done, leftovers still running; holds no slot.
                    Cell::from("linger").style(Style::default().fg(DIM))
                } else {
                    Cell::from(state_name(j.state)).style(state_style(j.state))
                },
                Cell::from(fmt::truncate(&app.project_of(j), 14)),
                Cell::from(j.session.as_deref().unwrap_or("-").chars().take(8).collect::<String>()),
                Cell::from(fmt::truncate(&app.agent_of(j), 10)),
                Cell::from(fmt::truncate(&cmd, cmd_w)),
                Cell::from(waited(app, j)),
                Cell::from(runtime(app, j)),
                Cell::from(cpu),
                Cell::from(mem),
                Cell::from(pids),
            ];
            Row::new(pick(cells))
        })
        .collect();
    let widths: Vec<Constraint> = cols.iter().zip(&keep).filter(|(_, k)| **k).map(|(c, _)| c.1).collect();

    if body.is_empty() {
        let msg = if app.filter.is_empty() {
            format!("No {} jobs.", app.tab.title().to_lowercase())
        } else {
            format!("No {} jobs match \"{}\".", app.tab.title().to_lowercase(), app.filter)
        };
        let mut lines = vec![header_line(&cols, &keep), Line::from(Span::styled(msg, Style::default().fg(DIM)))];
        if !app.daemon_online {
            lines.push(Line::from(Span::styled(
                "Daemon offline: showing scopes found in the cgroup tree; retrying.",
                Style::default().fg(WARN),
            )));
        }
        frame.render_widget(Paragraph::new(lines), table_area);
        return;
    }
    let table = Table::new(body, widths)
        .header(header)
        .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
        .highlight_symbol("▶");
    let mut state = TableState::default().with_selected(Some(app.sel));
    frame.render_stateful_widget(table, table_area, &mut state);
}

fn header_line<'a>(cols: &[(&'a str, Constraint, u16); 12], keep: &[bool]) -> Line<'a> {
    let s: Vec<&str> = cols.iter().zip(keep).filter(|(_, k)| **k).map(|(c, _)| c.0).collect();
    Line::from(Span::styled(s.join("  "), Style::default().fg(DIM).add_modifier(Modifier::BOLD)))
}

fn spark(frame: &mut Frame, area: Rect, title: String, data: &[u64], color: Color) {
    let block = Block::default().borders(Borders::TOP).title(title);
    let sp = Sparkline::default().block(block).data(data.iter().copied()).style(Style::default().fg(color));
    frame.render_widget(sp, area);
}

fn draw_detail(frame: &mut Frame, area: Rect, app: &App, id: u64) {
    let Some(j) = app.find_job(id) else {
        let p = Paragraph::new(format!("Job {id} is gone. Esc to go back."))
            .block(Block::default().borders(Borders::ALL).title(" job "));
        frame.render_widget(p, area);
        return;
    };
    let [info, mem_a, cpu_a, lim] = Layout::vertical([
        Constraint::Length(10),
        Constraint::Length(4),
        Constraint::Length(4),
        Constraint::Min(2),
    ])
    .areas(area);

    let scope_path = match (&app.slice_dir, &j.scope) {
        (Some(d), Some(s)) => d.join(s).display().to_string(),
        (None, Some(s)) => s.clone(),
        _ => "-".into(),
    };
    let kv = |k: &str, v: String| Line::from(vec![Span::styled(format!("{k:<9}"), Style::default().fg(DIM)), Span::raw(v)]);
    let dash = |o: &Option<String>| o.clone().unwrap_or_else(|| "-".into());
    let lines = vec![
        kv("command", j.command.clone().unwrap_or_else(|| "-".into())),
        kv("cwd", dash(&j.cwd)),
        kv("session", format!("{}  (project {})", dash(&j.session), app.project_of(j))),
        kv("agent", app.agent_of(j)),
        kv("tool use", dash(&j.tool_use_id)),
        kv("scope", scope_path),
        kv("lane", format!("{}   state {}   pid {}", j.lane, state_name(j.state), j.shell_pid.map(|p| p.to_string()).unwrap_or_else(|| "-".into()))),
        kv("timing", format!("waited {}   runtime {}", waited(app, j), runtime(app, j))),
    ];
    let title = format!(" job {} ", j.id);
    frame.render_widget(
        Paragraph::new(lines).wrap(Wrap { trim: false }).block(Block::default().borders(Borders::ALL).title(title)),
        info,
    );

    let live = app.live.get(&id);
    let mem: Vec<u64> = live.map(|l| l.mem_hist.iter().copied().collect()).unwrap_or_default();
    let cpu: Vec<u64> = live.map(|l| l.cpu_hist.iter().copied().collect()).unwrap_or_default();
    let mem_now = live.map(|l| fmt::bytes(l.mem)).unwrap_or_else(|| "-".into());
    let cpu_now = live.map(|l| format!("{:.0}%", l.cpu_pct)).unwrap_or_else(|| "-".into());
    spark(frame, mem_a, format!(" memory {mem_now} "), &mem, Color::Blue);
    spark(frame, cpu_a, format!(" cpu {cpu_now} "), &cpu, Color::Green);

    // Limit events: recorded by the daemon, plus live counters from the scope.
    let l = j.limits;
    let live_ev = live.map(|l| l.stats.memory_events);
    let mut ev = vec![
        Line::from(Span::styled("limit events", Style::default().fg(DIM))),
        Line::from(format!(
            "oom_kill {}   oom {}   max {}   high {}   cpu throttled {}",
            l.oom_kill, l.oom, l.max, l.high, l.nr_throttled
        )),
    ];
    if let Some(e) = live_ev {
        ev.push(Line::from(Span::styled(
            format!("live scope: oom_kill {}  max {}  high {}", e.oom_kill, e.max, e.high),
            Style::default().fg(DIM),
        )));
    }
    if l.oom_killed() {
        ev.push(Line::from(Span::styled("This job was OOM-killed: the shared memory limit was reached.", Style::default().fg(BAD))));
    } else if !l.any() {
        ev.push(Line::from(Span::styled("none", Style::default().fg(OK))));
    }
    frame.render_widget(Paragraph::new(ev), lim);
}

fn draw_footer(frame: &mut Frame, area: Rect, app: &App) {
    let line = if let Some(m) = &app.message {
        Line::from(Span::styled(m.clone(), Style::default().fg(WARN)))
    } else if app.mode == Mode::Filter {
        Line::from(vec![Span::styled("/", Style::default().fg(Color::Cyan)), Span::raw(app.filter.clone()), Span::styled("█", Style::default().fg(DIM)), Span::styled("   Enter keep · Esc clear", Style::default().fg(DIM))])
    } else {
        let mut s = String::from("k kill  p pause  r resume  P pause all  L limits  / filter  Tab tab  Enter detail  q quit");
        if app.detail.is_some() {
            s = "k kill  p pause  r resume  P pause all  L limits  Esc back  q quit".into();
        }
        if !app.filter.is_empty() {
            s = format!("filter: {}   {s}", app.filter);
        }
        Line::from(Span::styled(s, Style::default().fg(DIM)))
    };
    frame.render_widget(Paragraph::new(line), area);
}

fn centered(area: Rect, w: u16, h: u16) -> Rect {
    let w = w.min(area.width);
    let h = h.min(area.height);
    Rect::new(area.x + (area.width - w) / 2, area.y + (area.height - h) / 2, w, h)
}

fn popup(frame: &mut Frame, area: Rect, title: &str, lines: Vec<Line<'static>>, width: u16) {
    let r = centered(area, width, lines.len() as u16 + 2);
    frame.render_widget(Clear, r);
    let p = Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .block(Block::default().borders(Borders::ALL).title(title.to_string()).border_style(Style::default().fg(WARN)));
    frame.render_widget(p, r);
}

fn draw_confirm_kill(frame: &mut Frame, area: Rect, app: &App, id: u64) {
    let cmd = app.find_job(id).and_then(|j| j.command.clone()).unwrap_or_else(|| "?".into());
    let lines = vec![
        Line::from(format!("Kill job {id}? Every process in its scope is stopped.")),
        Line::from(Span::styled(fmt::truncate(&cmd, 58), Style::default().fg(DIM))),
        Line::from(""),
        Line::from("[y] kill    [any other key] cancel"),
    ];
    popup(frame, area, " Confirm kill ", lines, 64);
}

fn draw_limits(frame: &mut Frame, area: Rect, form: &LimitsForm) {
    let mut lines = vec![Line::from(Span::styled("Edit slice limits (runtime). Empty or 'infinity' = unlimited.", Style::default().fg(DIM)))];
    for (i, label) in LIMIT_LABELS.iter().enumerate() {
        let focused = i == form.focus;
        let changed = form.fields[i] != form.initial[i];
        let mut v = form.fields[i].clone();
        if focused {
            v.push('█');
        }
        let style = if focused { Style::default().add_modifier(Modifier::REVERSED) } else { Style::default() };
        lines.push(Line::from(vec![
            Span::raw(format!("{label:<11}")),
            Span::styled(format!("{v:<20}"), style),
            Span::styled(if changed { " *" } else { "" }, Style::default().fg(WARN)),
        ]));
    }
    lines.push(Line::from(""));
    match &form.error {
        Some(e) => lines.push(Line::from(Span::styled(e.clone(), Style::default().fg(BAD)))),
        None => lines.push(Line::from("")),
    }
    lines.push(Line::from("Tab/↑↓ field · Enter apply · Esc cancel"));
    popup(frame, area, " Slice limits ", lines, 66);
}

#[cfg(test)]
mod tests {
    use super::super::app::testutil::*;
    use super::super::app::Sample;
    use super::*;
    use crossterm::event::KeyCode;
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    fn render(app: &App, w: u16, h: u16) -> String {
        let mut t = Terminal::new(TestBackend::new(w, h)).unwrap();
        t.draw(|f| draw(f, app)).unwrap();
        let buf = t.backend().buffer();
        let mut out = String::new();
        for y in 0..buf.area.height {
            for x in 0..buf.area.width {
                out.push_str(buf[(x, y)].symbol());
            }
            out.push('\n');
        }
        out
    }

    fn has(s: &str, needle: &str) {
        assert!(s.contains(needle), "missing {needle:?} in:\n{s}");
    }

    #[test]
    fn main_screen_wide() {
        let app = sample_app();
        let s = render(&app, 140, 30);
        for n in [
            "ration · ration.slice",
            "daemon online",
            "mem",
            "9G / high 16G / max 20G",
            "quota 16 cores",
            "TasksMax 4096",
            "psi mem 1.5%  cpu 12.2%",
            "running 2/4",
            "queued 1",
            "services 1",
            "Running (2)",
            "Queued (1)",
            "Services (1)",
            "Recent (1)",
            "project",
            "session",
            "agent",
            "cargo build --release",
            "reviewer",
            "abcdef12",
            "ration",
            "400",
            "5G",
            "5s",
            "1m00s",
        ] {
            has(&s, n);
        }
        assert!(!s.contains("python -m http.server"), "service job belongs to another tab");
    }

    #[test]
    fn main_screen_narrow_drops_columns() {
        let app = sample_app();
        let s = render(&app, 80, 24);
        has(&s, "cargo build");
        assert!(!s.contains("session"));
        assert!(!s.contains("agent  "));
    }

    #[test]
    fn other_tabs() {
        let mut app = sample_app();
        app.handle_key(key(KeyCode::Tab));
        let s = render(&app, 140, 30);
        has(&s, "make -j32");
        has(&s, "queued");
        app.handle_key(key(KeyCode::Tab));
        let s = render(&app, 140, 30);
        has(&s, "python -m http.server 8000");
        app.handle_key(key(KeyCode::Tab));
        let s = render(&app, 140, 30);
        has(&s, "[OOM] cargo test");
        has(&s, "done");
    }

    #[test]
    fn offline_screen() {
        let mut app = sample_app();
        app.set_offline();
        let s = render(&app, 120, 24);
        has(&s, "daemon offline");
        has(&s, "No running jobs.");
        has(&s, "retrying");
        app.apply_sample(Sample {
            at_us: 5_000_000,
            slice: None,
            quota_cores: None,
            scopes: vec![(11, stats(2 << 20, 0))],
        });
        let s = render(&app, 120, 24);
        has(&s, "(daemon offline)");
        has(&s, "mem   n/a");
    }

    #[test]
    fn detail_screen() {
        let mut app = sample_app();
        app.handle_key(key(KeyCode::Enter));
        let s = render(&app, 120, 34);
        for n in [
            "job 1",
            "cargo build --release",
            "/home/u/proj/ration",
            "tool use",
            "job-1.scope",
            "memory 5G",
            "cpu 400%",
            "limit events",
            "oom_kill 0",
            "Esc back",
        ] {
            has(&s, n);
        }
    }

    #[test]
    fn detail_shows_oom() {
        let mut app = sample_app();
        app.tab = Tab::Recent;
        app.sync_selection();
        app.handle_key(key(KeyCode::Enter));
        let s = render(&app, 120, 34);
        has(&s, "OOM-killed");
        has(&s, "oom_kill 1");
    }

    #[test]
    fn kill_confirm_popup() {
        let mut app = sample_app();
        app.handle_key(ch('k'));
        let s = render(&app, 120, 30);
        has(&s, "Confirm kill");
        has(&s, "Kill job 1?");
        has(&s, "[y] kill");
    }

    #[test]
    fn limits_popup_and_persist_prompt() {
        let mut app = sample_app();
        app.handle_key(ch('L'));
        let s = render(&app, 120, 30);
        has(&s, "Slice limits");
        has(&s, "MemoryHigh");
        has(&s, "16G");
        has(&s, "1600%");
        app.handle_key(key(KeyCode::Backspace));
        app.handle_key(ch('x'));
        app.handle_key(key(KeyCode::Enter));
        let s = render(&app, 120, 30);
        has(&s, "bad size");
        app.mode = Mode::PersistPrompt(vec![ration_cgroup::UnitProperty::MemoryHigh(Some(8 << 30))]);
        let s = render(&app, 120, 30);
        has(&s, "Make permanent?");
        has(&s, "MemoryHigh=8589934592");
    }

    #[test]
    fn filter_bar_and_empty_match() {
        let mut app = sample_app();
        app.handle_key(ch('/'));
        for c in "zzz".chars() {
            app.handle_key(ch(c));
        }
        let s = render(&app, 120, 24);
        has(&s, "/zzz");
        has(&s, "No running jobs match \"zzz\".");
    }

    #[test]
    fn tiny_terminal_does_not_panic() {
        let mut app = sample_app();
        render(&app, 20, 5);
        app.handle_key(ch('L'));
        render(&app, 30, 8);
        app.mode = Mode::Normal;
        app.handle_key(key(KeyCode::Enter));
        render(&app, 10, 3);
    }
}
