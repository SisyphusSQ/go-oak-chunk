package mysql

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"strconv"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"github.com/SisyphusSQ/go-oak-chunk/v3/conf"
)

func NewMysqlClient(t *conf.Config) (*sql.DB, error) {
	dsn := t.User + ":" + t.Password + "@(" + t.Host + ":" + strconv.Itoa(t.Port) + ")/" + t.Database
	dsn += "?checkConnLiveness=true"
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	// 分区并发策略每个 worker 至少占用一条连接(SELECT + DELETE 事务),
	// 再加上元信息/从库延迟探测借用的连接, 所以连接上限随并发抬高,
	// 并预留 2 条余量。非分区路径(PartitionConcurrency<=0)保持原来的 10。
	maxConns := 10
	if t.PartitionConcurrency+2 > maxConns {
		maxConns = t.PartitionConcurrency + 2
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	return db, nil
}

func NewMysqlClientForSlave(t *conf.Config, host string) (*sql.DB, error) {
	return NewMysqlClientForSlaveAtPort(t, host, 0)
}

// NewMysqlClientForSlaveAtPort uses the discovered port, or the configured port when it is zero.
func NewMysqlClientForSlaveAtPort(t *conf.Config, host string, port int) (*sql.DB, error) {
	db, err := sql.Open("mysql", replicaDSN(t, host, port))
	if err != nil {
		return nil, errors.New("invalid replica connection configuration")
	}
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(5)
	return db, nil
}

func replicaDSN(t *conf.Config, host string, port int) string {
	if port == 0 {
		port = t.Port
	}
	cfg := driver.NewConfig()
	cfg.User, cfg.Passwd, cfg.DBName = t.User, t.Password, t.Database
	cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(host, strconv.Itoa(port))
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 2*time.Second, 2*time.Second, 2*time.Second
	return cfg.FormatDSN()
}

func CheckVersion(client *sql.DB) (version string, err error) {
	return CheckVersionContext(context.Background(), client)
}

func CheckVersionContext(ctx context.Context, client *sql.DB) (version string, err error) {
	err = client.QueryRowContext(ctx, "select @@version").Scan(&version)
	if err != nil {
		return "", err
	}
	return version, nil
}
