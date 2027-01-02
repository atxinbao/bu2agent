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

use std::sync::Mutex;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, WebviewWindow, WindowEvent};
use tauri_plugin_global_shortcut::{GlobalShortcut, Shortcut};

use crate::settings_store::{self, DEFAULT_SPOTLIGHT_SHORTCUT};

/// Runtime status of the spotlight global shortcut.
#[derive(Debug, Clone)]
pub struct SpotlightShortcutStatus {
    pub shortcut: String,
    pub registered: bool,
    pub error: Option<String>,
}

/// Shared state tracking the active global shortcut and any registration error.
pub struct SpotlightShortcutState(Mutex<SpotlightShortcutStatus>);

impl Default for SpotlightShortcutState {
    fn default() -> Self {
        Self(Mutex::new(SpotlightShortcutStatus {
            shortcut: DEFAULT_SPOTLIGHT_SHORTCUT.to_string(),
            registered: false,
            error: None,
        }))
    }
}

impl SpotlightShortcutState {
    pub fn snapshot(&self) -> SpotlightShortcutStatus {
        self.0
            .lock()
            .map(|s| s.clone())
            .unwrap_or(SpotlightShortcutStatus {
                shortcut: DEFAULT_SPOTLIGHT_SHORTCUT.to_string(),
                registered: false,
                error: Some("shortcut state lock poisoned".to_string()),
            })
    }

    fn set(&self, status: SpotlightShortcutStatus) {
        if let Ok(mut guard) = self.0.lock() {
            *guard = status;
        }
    }
}

/// Parse and validate a user-configured global shortcut string.
/// Requires at least one modifier key to avoid capturing plain typing keys.
pub fn parse_spotlight_shortcut(raw: &str) -> Result<(String, Shortcut), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err("快捷键不能为空且长度不能超过 64 个字符".to_string());
    }
    let parsed: Shortcut = trimmed
        .parse()
        .map_err(|e| format!("无法解析快捷键 \"{trimmed}\"：{e}"))?;
    if parsed.mods.is_empty() {
        return Err("全局快捷键必须包含至少一个修饰键（如 Option、Cmd、Ctrl、Shift）".to_string());
    }
    Ok((trimmed.to_string(), parsed))
}

/// Apply a shortcut at runtime without crashing when the OS plugin is absent (unit tests)
/// or when another app holds the hotkey.
pub fn apply_spotlight_shortcut<R: tauri::Runtime>(
    app: &AppHandle<R>,
    raw: &str,
    state: &SpotlightShortcutState,
    strict_on_conflict: bool,
) -> Result<SpotlightShortcutStatus, String> {
    let (normalized, parsed) = parse_spotlight_shortcut(raw)?;
    let Some(gs) = app.try_state::<GlobalShortcut<R>>() else {
        // Test MockRuntime does not mount the OS global-shortcut plugin.
        let status = SpotlightShortcutStatus {
            shortcut: normalized,
            registered: true,
            error: None,
        };
        state.set(status.clone());
        return Ok(status);
    };
    let prev = state.snapshot();
    let _ = gs.unregister_all();
    match gs.register(parsed) {
        Ok(()) => {
            let status = SpotlightShortcutStatus {
                shortcut: normalized,
                registered: true,
                error: None,
            };
            state.set(status.clone());
            Ok(status)
        }
        Err(err) => {
            let err_msg = err.to_string();
            if strict_on_conflict {
                if prev.registered {
                    if let Ok((_, prev_parsed)) = parse_spotlight_shortcut(&prev.shortcut) {
                        if gs.register(prev_parsed).is_ok() {
                            return Err(format!(
                                "快捷键注册失败（可能与系统输入法或其他应用冲突）：{err_msg}"
                            ));
                        }
                    }
                }
                state.set(SpotlightShortcutStatus {
                    shortcut: prev.shortcut,
                    registered: false,
                    error: Some(err_msg.clone()),
                });
                Err(format!(
                    "快捷键注册失败（可能与系统输入法或其他应用冲突）：{err_msg}"
                ))
            } else {
                let status = SpotlightShortcutStatus {
                    shortcut: normalized,
                    registered: false,
                    error: Some(err_msg),
                };
                state.set(status.clone());
                Ok(status)
            }
        }
    }
}

/// Register the persisted (or default) spotlight shortcut during app setup.
/// Registration failures are recorded in state and never block app startup.
pub fn init_spotlight_shortcut(app: &AppHandle) {
    let configured = settings_store::load_settings()
        .spotlight_shortcut
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_SPOTLIGHT_SHORTCUT.to_string());
    if let Some(state) = app.try_state::<SpotlightShortcutState>() {
        match apply_spotlight_shortcut(app, &configured, &state, false) {
            Ok(status) if !status.registered => {
                eprintln!(
                    "[spotlight] shortcut `{}` not registered ({}); use top-bar button or rebind in Settings",
                    status.shortcut,
                    status.error.unwrap_or_default()
                );
            }
            Err(err) => {
                eprintln!("[spotlight] invalid stored shortcut `{configured}`: {err}");
                state.set(SpotlightShortcutStatus {
                    shortcut: configured,
                    registered: false,
                    error: Some(err),
                });
            }
            Ok(_) => {}
        }
    }
}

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
