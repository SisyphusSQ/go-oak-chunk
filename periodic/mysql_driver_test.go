package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
)

// mysqlScript is deliberately connector-only. It never consults a DSN.
type mysqlScript struct {
	observeSQL              func(context.Context, string)
	observeBegin            func(context.Context)
	query                   func(string, []driver.NamedValue) (driver.Rows, error)
	exec                    func(string, []driver.NamedValue) (driver.Result, error)
	begin, commit, rollback func() error
	beginOpts               func(driver.TxOptions) error
}

func newScriptConn(t *testing.T, s *mysqlScript) *sql.Conn {
	t.Helper()
	db := sql.OpenDB(s)
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}
func (s *mysqlScript) Driver() driver.Driver                        { return s }
func (s *mysqlScript) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (*mysqlScript) Open(string) (driver.Conn, error)               { return nil, errors.New("unexpected open") }
func (*mysqlScript) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (*mysqlScript) Close() error { return nil }
func (*mysqlScript) CheckNamedValue(v *driver.NamedValue) error {
	if _, ok := v.Value.(uint64); ok {
		return nil
	}
	return driver.ErrSkip
}
func (s *mysqlScript) QueryContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.query == nil {
		return nil, errors.New("unexpected query")
	}
	if s.observeSQL != nil {
		s.observeSQL(ctx, q)
	}
	return s.query(q, a)
}
func (s *mysqlScript) ExecContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.exec == nil {
		return nil, errors.New("unexpected exec")
	}
	if s.observeSQL != nil {
		s.observeSQL(ctx, q)
	}
	return s.exec(q, a)
}
func (s *mysqlScript) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.observeBegin != nil {
		s.observeBegin(ctx)
	}
	if s.beginOpts != nil {
		if err := s.beginOpts(opts); err != nil {
			return nil, err
		}
	} else if opts != (driver.TxOptions{}) {
		return nil, errors.New("unexpected transaction options")
	}
	return s.Begin()
}
func (s *mysqlScript) Begin() (driver.Tx, error) {
	if s.begin != nil {
		if err := s.begin(); err != nil {
			return nil, err
		}
	}
	return s, nil
}
func (s *mysqlScript) Commit() error {
	if s.commit != nil {
		return s.commit()
	}
	return nil
}
func (s *mysqlScript) Rollback() error {
	if s.rollback != nil {
		return s.rollback()
	}
	return nil
}

type scriptedRows struct {
	names []string
	data  [][]driver.Value
}

func mysqlRows(names string, data ...[]driver.Value) driver.Rows {
	return &scriptedRows{strings.Split(names, ","), data}
}
func (r *scriptedRows) Columns() []string { return r.names }
func (*scriptedRows) Close() error        { return nil }
func (r *scriptedRows) Next(dst []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	copy(dst, r.data[0])
	r.data = r.data[1:]
	return nil
}
