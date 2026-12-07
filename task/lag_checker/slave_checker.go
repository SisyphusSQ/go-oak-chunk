package lag_checker

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/SisyphusSQ/go-oak-chunk/v3/conf"
	"github.com/SisyphusSQ/go-oak-chunk/v3/internal/replicastatus"
	"github.com/SisyphusSQ/go-oak-chunk/v3/log"
	"github.com/SisyphusSQ/go-oak-chunk/v3/mysql"
	"github.com/SisyphusSQ/go-oak-chunk/v3/utils/string_utils"
)

type SlaveChecker struct {
	MaxLag int64
	Slaves []*slaveInfo
}

type slaveInfo struct {
	MysqlClient *sql.DB
	lagSql      string
}

var errUnavailable = errors.New("replica lag unavailable")

func unavailable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errUnavailable
}

func NewSlaveChecker(masterClient *sql.DB, config *conf.Config) (*SlaveChecker, error) {
	return NewSlaveCheckerWithContext(context.Background(), masterClient, config)
}

func NewSlaveCheckerWithContext(ctx context.Context, masterClient *sql.DB, config *conf.Config) (*SlaveChecker, error) {
	if config.NoSlaves {
		return nil, nil
	}

	hosts, err := discover(ctx, masterClient)
	if err != nil {
		return nil, err
	}
	include := strings.Split(config.IncludeSlaves, ",")
	exclude := strings.Split(config.ExcludeSlaves, ",")
	checker := &SlaveChecker{}
	for _, host := range hosts {
		if config.IncludeSlaves != "" && !string_utils.ContainsAny(host.Host, include) {
			continue
		}
		if config.ExcludeSlaves != "" && string_utils.ContainsAny(host.Host, exclude) {
			continue
		}
		client, err := mysql.NewMysqlClientForSlaveAtPort(config, host.Host, host.Port)
		if err != nil {
			checker.Close()
			return nil, unavailable(ctx)
		}
		_, status, err := checkCommands(ctx, client)
		if err != nil {
			_ = client.Close()
			checker.Close()
			return nil, err
		}
		checker.Slaves = append(checker.Slaves, &slaveInfo{MysqlClient: client, lagSql: status})
	}
	if len(checker.Slaves) == 0 {
		return nil, errUnavailable
	}
	return checker, nil
}

func checkCommands(ctx context.Context, db *sql.DB) (string, string, error) {
	version, err := mysql.CheckVersionContext(ctx, db)
	if err != nil {
		return "", "", unavailable(ctx)
	}
	return replicastatus.Commands(version)
}

func discover(ctx context.Context, db *sql.DB) ([]mysql.SlaveHost, error) {
	query, _, err := checkCommands(ctx, db)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, unavailable(ctx)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, unavailable(ctx)
	}
	var hosts []mysql.SlaveHost
	for rows.Next() {
		var host mysql.SlaveHost
		foundPort := false
		dest := make([]any, len(columns))
		for i, col := range columns {
			switch strings.ToLower(col) {
			case "host":
				dest[i] = &host.Host
			case "port":
				dest[i] = &host.Port
				foundPort = true
			default:
				dest[i] = new(sql.RawBytes)
			}
		}
		if err := rows.Scan(dest...); err != nil || host.Host == "" || !foundPort || host.Port < 0 || host.Port > 65535 {
			return nil, unavailable(ctx)
		}
		hosts = append(hosts, host)
	}
	if rows.Err() != nil {
		return nil, unavailable(ctx)
	}
	return hosts, nil
}

func (s *SlaveChecker) CheckLag(ctx context.Context) error {
	if len(s.Slaves) == 0 {
		return errUnavailable
	}
	var maxLag int64
	for _, sl := range s.Slaves {
		lag, err := s.getSlaveLag(ctx, sl.MysqlClient, sl.lagSql)
		if err != nil {
			return err
		}
		maxLag = max(maxLag, lag)
	}
	s.MaxLag = maxLag
	log.Logger.Debugf("Maximum replica lag in seconds: %d", maxLag)
	return nil
}

func (s *SlaveChecker) Close() {
	for _, sl := range s.Slaves {
		_ = sl.MysqlClient.Close()
	}
}

func (s *SlaveChecker) getSlaveLag(ctx context.Context, client *sql.DB, lagSql string) (int64, error) {
	rows, err := client.QueryContext(ctx, lagSql)
	if err != nil {
		return 0, unavailable(ctx)
	}
	lag, _, err := replicastatus.Read(rows, "", false)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, err
	}
	return int64(lag / time.Second), nil
}
