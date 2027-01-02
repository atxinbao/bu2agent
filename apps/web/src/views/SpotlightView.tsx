// Spotlight window (R4, Q-R-06): the slim search
// box rendered inside the `spotlight` window the
// shell creates. Enter submits the query to the
// shell (`spotlight_submit`), which shows the main
// window and emits the `spotlight-query` event the
// main window listens for. Esc hides the window
// (`hide_spotlight`).
//
// These two shell commands do not exist yet —
// they are the shell implementer's part of R4. If
// a command is missing, invoke rejects and the
// box says so instead of failing silently.

import { invoke } from "@tauri-apps/api/core";
import { useEffect, useRef, useState } from "react";

export function SpotlightView() {
  const [query, setQuery] = useState("");
  const [error, setError] = useState<string | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    const focusInput = () => {
      inputRef.current?.focus();
      inputRef.current?.select();
    };
    focusInput();
    window.addEventListener("focus", focusInput);
    return () => window.removeEventListener("focus", focusInput);
  }, []);

  async function submit() {
    const text = query.trim();
    if (text === "") {
      return;
    }
    try {
      await invoke("spotlight_submit", { query: text });
      setQuery("");
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }

  async function hide() {
    try {
      await invoke("hide_spotlight");
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }

  return (
    <div className="spotlight">
      <input
        ref={inputRef}
        type="search"
        value={query}
        autoFocus
        placeholder="搜索…（回车到主窗口搜索，Esc 关闭）"
        aria-label="悬浮搜索"
        onChange={(event) => setQuery(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Enter") {
            event.preventDefault();
            void submit();
          } else if (event.key === "Escape") {
            event.preventDefault();
            void hide();
          }
        }}
      />
      {error !== null && <p className="error">{error}</p>}
    </div>
  );
}
