# Independent OceanBase partition binding diagnostics

Install SetPartitionDiagnosticV2 before Run on an independent partition runner.
The return value reports successful registration. Only one of V1 or V2 can be
installed, once. The coordinator calls it synchronously. Keep callbacks short.
Callback panics are isolated. This interface provides no write authorization.

V2 retains V1's point, reason, batch, slot, deadline slot, guard entry flag
and durations. A failed prepare may have a diagnostic number without an
issued batch. Guard entry alone does not prove an intent was persisted.
The extra map is nil for budget events. A binding event has exactly these
fields. Treat a missing or unrecognized map as absent.

| Field | Allowed values |
| --- | --- |
| version | 2 |
| value | missing (SQL NULL), zero, one, other, unread |
| name, source, flags | match, mismatch, unknown |
| modified | cold (cold modified vars), other, unread |
| state, isolation, backend, transaction, previous | same, changed, no_baseline, unavailable |
| cache | unchecked, disabled, miss, expired, hit |
| clear | unknown, budget, lock_wait |

State compares with the required active or idle state. Backend and transaction
compare with the first pinned proof. Isolation compares with the pre-BEGIN
observation. Previous compares the verified route before safety checks with
the last successful preparation on that slot in the same pipeline, even if
the previous transaction later rolled back. Clear describes the most recent
whole-cache invalidation. A backend cache miss says nothing about plan hits.
Metadata and value are independent. A mismatched variable or an unread row
provides no reliable marker. Modified is a label only.

V2 uses the same statements and rejection order as V1. Initialization and
non-independent runs keep their existing diagnostics. Unknown post-delete
outcomes remain frozen. No diagnostic is a commit or rollback receipt.
