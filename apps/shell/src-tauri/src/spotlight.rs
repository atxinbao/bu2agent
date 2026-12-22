//! R4 spotlight window (Option+Space, §12 Q-R-06).
//!
//! The spotlight window is declared in `tauri.conf.json`
//! (`label: "spotlight"`, frameless, always-on-top, hidden at
//! startup). The web frontend tells the two windows apart by
//! reading its own window label
//! (`getCurrentWindow().label`); the URL is the same
//! `index.html` for both, with no query parameter.
//!
//! Commands (called by the frontend and, for the toggle, by the
//! global-shortcut handler in `main.rs`):
//!
//! * `show_spotlight` — show + focus the spotlight window.
//! * `hide_spotlight` — hide it (Esc key in the frontend).
//! * `spotlight_submit` — hide the spotlight, show + focus the
//!   main window, and emit a `spotlight-query` event to the main
//!   window with payload `{"query": "..."}`; the main window
//!   fills the search box and runs the search.
//!
//! Blur-hide is registered in Rust at startup
//! (`register_spotlight_window`): losing focus hides the
//! window. All helpers return `false` instead of panicking
//! when a window label is missing (a config regression must
//! never crash the shell); failures are `let _ =` ignored
//! deliberately — a window call that fails has no recovery
//! path at this layer.

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, WebviewWindow, WindowEvent};

/// Label of the spotlight window (see `tauri.conf.json`).
pub const SPOTLIGHT_LABEL: &str = "spotlight";
/// Label of the main window (see `tauri.conf.json`).
pub const MAIN_LABEL: &str = "main";

/// Payload of the `spotlight-query` event delivered to the main
/// window by `spotlight_submit`.
#[derive(Serialize, Clone)]
pub struct SpotlightQuery {
    pub query: String,
}

fn spotlight_window(app: &AppHandle) -> Option<WebviewWindow> {
    app.get_webview_window(SPOTLIGHT_LABEL)
}

fn main_window(app: &AppHandle) -> Option<WebviewWindow> {
    app.get_webview_window(MAIN_LABEL)
}

/// Show the spotlight window and focus it. Returns `false`
/// when the window does not exist.
pub fn show_spotlight_window(app: &AppHandle) -> bool {
    let Some(window) = spotlight_window(app) else {
        return false;
    };
    let _ = window.show();
    let _ = window.set_focus();
    true
}

/// Hide the spotlight window. Returns `false` when the window
/// does not exist.
pub fn hide_spotlight_window(app: &AppHandle) -> bool {
    let Some(window) = spotlight_window(app) else {
        return false;
    };
    let _ = window.hide();
    true
}

/// Toggle the spotlight window (global-shortcut handler):
/// visible → hide, hidden → show + focus. Returns `false`
/// when the window does not exist.
pub fn toggle_spotlight(app: &AppHandle) -> bool {
    let Some(window) = spotlight_window(app) else {
        return false;
    };
    if window.is_visible().unwrap_or(false) {
        let _ = window.hide();
    } else {
        let _ = window.show();
        let _ = window.set_focus();
    }
    true
}

/// Attach the hide-on-blur handler to the spotlight window
/// (called once from `setup`). Losing focus hides the window.
/// A missing window only logs; it never blocks startup.
pub fn register_spotlight_window(app: &AppHandle) {
    let Some(window) = spotlight_window(app) else {
        eprintln!("[spotlight] no window labelled `spotlight`; blur-hide not registered");
        return;
    };
    let hidden = window.clone();
    window.on_window_event(move |event| {
        if let WindowEvent::Focused(false) = event {
            let _ = hidden.hide();
        }
    });
}

/// Show + focus the spotlight window (frontend command).
#[tauri::command]
pub fn show_spotlight(app: AppHandle) -> bool {
    show_spotlight_window(&app)
}

/// Hide the spotlight window (frontend command; Esc key).
#[tauri::command]
pub fn hide_spotlight(app: AppHandle) -> bool {
    hide_spotlight_window(&app)
}

/// Route a spotlight query to the main window (frontend
/// command, argument `{"query": "..."}`): hide the spotlight,
/// show + focus the main window, and emit `spotlight-query`
/// with payload `{"query": "..."}` to it. The main window
/// fills the search box and runs the search. Returns `false`
/// when the main window does not exist.
#[tauri::command]
pub fn spotlight_submit(app: AppHandle, query: String) -> bool {
    // Hide first: focusing the main window would hide the
    // spotlight anyway via the blur handler.
    let _ = hide_spotlight_window(&app);
    let Some(main) = main_window(&app) else {
        return false;
    };
    let _ = main.show();
    let _ = main.unminimize();
    let _ = main.set_focus();
    let _ = main.emit("spotlight-query", SpotlightQuery { query });
    true
}
