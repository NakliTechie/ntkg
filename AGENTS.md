# stela — Agent Instructions

- **Tier:** Tool (single-file Rust + SQLite library, CLI, and stdio MCP server; zero external servers, removable AI).
- **Build order:** Feature complete → Benchmark → Optimise. Never tune queries or storage before a benchmark number exists.
- **Two doors, one core:** Every CLI subcommand and MCP tool dispatches through `Stela` in `src/lib.rs` and is declared in `manifest()`.

## Verification budget

- Complete the full batch before running `cargo test`; do not run tests between intermediate edits.
- Run only checks covering the changed batch.
- Put any generated benchmark/test DBs in one temp directory capped at 5,000 files and 500 MB, and delete on exit.
- One diagnostic batch per failure naming 2–4 hypotheses up front.
- Log any artifact >50 MB or >1,000 files in `plan/disk-footprint.md`.
