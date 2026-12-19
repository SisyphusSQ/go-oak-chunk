package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

// Classify here, before errors from other writers can be joined. Never return
// the underlying error or treat its text as transaction outcome evidence.
func obCommitDiagnostic(cause error, before, elapsed time.Duration) OBCommitDiagnostic {
	d := OBCommitDiagnostic{Kind: "commit", Before: before, Elapsed: elapsed}
	var server *mysql.MySQLError
	var network net.Error
	switch {
	case errors.As(cause, &server) && server != nil && server.Number != 0:
		d.Kind, d.ErrorNumber = "server", server.Number
	case errors.Is(cause, context.DeadlineExceeded):
		d.Kind = "deadline"
	case errors.Is(cause, context.Canceled):
		d.Kind = "canceled"
	case errors.Is(cause, sql.ErrTxDone):
		d.Kind = "transaction_done"
	case errors.Is(cause, sql.ErrConnDone), errors.Is(cause, driver.ErrBadConn), errors.Is(cause, mysql.ErrInvalidConn):
		d.Kind = "connection_lost"
	case errors.Is(cause, io.EOF), errors.Is(cause, io.ErrUnexpectedEOF):
		d.Kind = "incomplete_response"
	case errors.As(cause, &network) && network.Timeout():
		d.Kind = "timeout"
	}
	return d
}
