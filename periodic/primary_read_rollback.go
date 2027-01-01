package periodic

import "errors"

// Only readSegment can construct this evidence. Keep ErrRollback for callers
// that discard an unusable writer without classifying the interrupted operation.
type primaryReadRollback struct{ cause error }

func (primaryReadRollback) Error() string     { return "periodic: primary read rollback unconfirmed" }
func (e primaryReadRollback) Unwrap() []error { return []error{e.cause, ErrRollback} }

// IsPrimaryReadRollback reports an unconfirmed rollback of the SELECT-only
// transaction. Check the direct Run error before joining any other failures.
// The connection must still be discarded and stop verified independently.
func IsPrimaryReadRollback(err error) bool {
	e, ok := err.(primaryReadRollback)
	return ok && e.cause != nil && !errors.Is(e.cause, ErrRollback) &&
		!errors.Is(e.cause, ErrCommitUnknown) && !errors.Is(e.cause, ErrReceipt)
}
