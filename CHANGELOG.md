# Changes

## 0.12.0 (unreleased)

- Use `update_pending` to edit a draft and `approve_in_place` to keep its ID. Approval validates the scope and retires replacements in the same transaction. Supply `approved_at` for historical decisions. Approval defaults to the explicit edit record time when supplied, otherwise to the current time. Closed drafts stay out of dated queues.
- With a new ID, `approve_with_edits` leaves a retired pending row for audit. Previous releases marked that row active. Existing databases need an audit of old edited approvals because ordinary superseded facts can have the same fields.
- Use `reject_at` to supply a decision time or `reject_by` to record the current time. Both store the time in `retired_recorded_at`. The change feed reports approved facts at approval time and excludes pending and rejected drafts.
- `query` now returns zero rows for an empty scope list. Supply explicit scopes or use `list` for unrestricted access. `query_known_at` applies a separate knowledge cutoff to approved facts, while `valid_as_of` controls the effective date.
- Add `require_single_item_coverage: false` to exhaustive `RetrieveOptions` literals or use `..Default::default()`. Set it to true to require one hit to match more than half the distinct query terms after stop-word removal. The command-line flag is `--require-single-item-coverage` for both retrieve and check-answerable.
