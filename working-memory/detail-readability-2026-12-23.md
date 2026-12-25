# Detail readability — 2026-12-23

User requested indentation and colour for agents and other record displays.
Windowed render_detail_sections now captures DetailSnapshot cards: cyan/bold
section headings, indented aligned bold labels, wrapped values with aligned
continuations, and dimmed explicit (empty) values. Long labels get a separate
line in narrow panes. Compact lists stay tabular; plain-text grouped tables
remain unchanged. No ANSI escapes are added to stored output. NO_COLOR presence
(including an empty value) disables colours while retaining bold/indentation.
Snapshots retain styles through resize/F9 and bound retained fields by wrapped
line count. Curses attributes apply only while painting the workspace.

Validation: 48 command-output/workspace tests passed, including style draw calls,
Unicode widths, immutable snapshot values, resizing, monochrome mode and bounded
scrollback. Targeted Ruff and whitespace checks passed. Existing iso639 warning.

Built dist/deb/liuxin-alpha_0.14.1_amd64.deb with consistent version declarations.
SHA256: 3f8be5e1401e9315603394d32eff5de4c79e538c5b752f257b7128a97c5c20af.
Extracted package passed styled-card layout checks and the real catalogue list
workflow (paging/sorting/export/relations). Eleven source files match package.
Build/check logs and report are copied beside the artifact. No installation,
commit or push. The separate Rust-provider goal remains paused.
