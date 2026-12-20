package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func partTestTarget() Target {
	return Target{
		Resource:   "mysql-part-1",
		ServerUUID: "11111111-1111-1111-1111-111111111111",
		Schema:     "app",
		Table:      "events",
	}
}

func partTestSpec() Spec {
	return Spec{
		RequireFullBatch: true,
		Target:           partTestTarget(),
		Strategy:         MySQLPartition,
		TimeColumn:       "created_at",
		CutoffUTC:        time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func newMySQL80PartitionScript(partRows [][]driver.Value, innodbRows [][]driver.Value, explainFn func(string) driver.Rows) *mysqlScript {
	return &mysqlScript{
		query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.HasPrefix(q, "SELECT @@server_uuid"):
				return mysqlRows("uuid,u,db,id,tz,v,ac", []driver.Value{
					"11111111-1111-1111-1111-111111111111", "cleaner@10.0.0.1", "app", int64(42), "+00:00", "8.0.36", int64(1),
				}), nil
			case strings.Contains(q, "information_schema.PARTITIONS"):
				return mysqlRows("PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION,SUBPARTITION_NAME", partRows...), nil
			case strings.Contains(q, "information_schema.INNODB_TABLES"):
				return mysqlRows("NAME,TABLE_ID", innodbRows...), nil
			case strings.HasPrefix(q, "SELECT VERSION(),CURRENT_USER(),@@session.foreign_key_checks"):
				return mysqlRows("v,u,fk", []driver.Value{"8.0.36", "cleaner@10.0.0.1", int64(1)}), nil
			case q == "SELECT @@global.partial_revokes":
				return mysqlRows("pr", []driver.Value{int64(0)}), nil
			case strings.Contains(q, "information_schema.USER_PRIVILEGES"):
				return mysqlRows("g,a,t,u", []driver.Value{int64(1), int64(1), int64(0), int64(0)}), nil
			case strings.Contains(q, "information_schema.COLUMNS"):
				return mysqlRows("tt,eng,cn,ct,col,mb,dp,nul,ex",
					[]driver.Value{"BASE TABLE", "InnoDB", "id", "bigint(20)", "", int64(0), nil, "NO", ""},
					[]driver.Value{"BASE TABLE", "InnoDB", "created_at", "datetime", "", int64(0), int64(0), "NO", ""},
				), nil
			case strings.Contains(q, "information_schema.STATISTICS"):
				return mysqlRows("INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,INDEX_TYPE,SUB_PART,COLLATION,IS_VISIBLE",
					[]driver.Value{"PRIMARY", int64(1), "id", "BTREE", nil, "A", "YES"},
					[]driver.Value{"PRIMARY", int64(2), "created_at", "BTREE", nil, "A", "YES"},
					[]driver.Value{"idx_ts", int64(1), "created_at", "BTREE", nil, "A", "YES"},
				), nil
			case strings.HasPrefix(q, "EXPLAIN "):
				if explainFn != nil {
					return explainFn(q), nil
				}
				part := "p2025Q1"
				if strings.Contains(q, "`p2025Q2`") {
					part = "p2025Q2"
				}
				return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
					[]driver.Value{int64(1), "SIMPLE", "events", part, "range", "idx_ts", "idx_ts", "5", nil, int64(10), "100.00", "Using where; Using index"},
				), nil
			case strings.Contains(q, "COUNT(*)"):
				return mysqlRows("c", []driver.Value{int64(3)}), nil
			default:
				return nil, errors.New("unexpected query: " + q)
			}
		},
	}
}

func TestMySQLPartitionPlanMySQL80Naming(t *testing.T) {
	ctx := context.Background()
	script := newMySQL80PartitionScript(
		[][]driver.Value{
			{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil},
			{"p2025Q2", "RANGE", "TO_DAYS(`created_at`)", nil},
		},
		// MySQL 8.0 uses lowercase #p# and lowercases partition names in INNODB_TABLES.NAME.
		[][]driver.Value{
			{"app/events#p#p2025q1", int64(1101)},
			{"app/events#p#p2025q2", int64(1102)},
		},
		nil,
	)
	conn := newScriptConn(t, script)
	var eng MySQLPartitionEngine
	plan, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	if plan.Version != string(MySQLPartition) || plan.Index != "idx_ts" {
		t.Fatalf("unexpected plan version=%q index=%q", plan.Version, plan.Index)
	}
	if len(plan.Partitions) != 2 || plan.Partitions[0] != "p2025Q1" || plan.Partitions[1] != "p2025Q2" {
		t.Fatalf("unexpected partitions: %v", plan.Partitions)
	}
	if plan.TableIDs["p2025Q1"] != 1101 || plan.TableIDs["p2025Q2"] != 1102 {
		t.Fatalf("unexpected tableIDs: %v", plan.TableIDs)
	}
	if plan.Count.State != "exact" || plan.Count.Rows != 6 {
		t.Fatalf("unexpected count: %+v", plan.Count)
	}
	if len(plan.Spec.Target.TableID) != 64 || len(plan.Digest) != 64 {
		t.Fatalf("expected 64-hex tableID and digest, got %q / %q", plan.Spec.Target.TableID, plan.Digest)
	}
}

func TestMySQLPartitionRejectsNonPartitionedAndSubpartitioned(t *testing.T) {
	ctx := context.Background()
	var eng MySQLPartitionEngine

	t.Run("non-partitioned rejected", func(t *testing.T) {
		script := newMySQL80PartitionScript(
			[][]driver.Value{{nil, nil, nil, nil}},
			nil,
			nil,
		)
		conn := newScriptConn(t, script)
		if _, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for non-partitioned table, got %v", err)
		}
	})

	t.Run("subpartitioned rejected", func(t *testing.T) {
		script := newMySQL80PartitionScript(
			[][]driver.Value{
				{"p0", "RANGE", "TO_DAYS(`created_at`)", "p0sp0"},
				{"p0", "RANGE", "TO_DAYS(`created_at`)", "p0sp1"},
			},
			nil,
			nil,
		)
		conn := newScriptConn(t, script)
		if _, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for subpartitioned table, got %v", err)
		}
	})

	t.Run("innodb subpartition #sp# rejected", func(t *testing.T) {
		script := newMySQL80PartitionScript(
			[][]driver.Value{{"p0", "RANGE", "TO_DAYS(`created_at`)", nil}},
			[][]driver.Value{{"app/events#p#p0#sp#sp0", int64(2001)}},
			nil,
		)
		conn := newScriptConn(t, script)
		if _, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrIdentity) {
			t.Fatalf("expected ErrIdentity for #sp# catalog entry, got %v", err)
		}
	})

	t.Run("mysql 8.0 rejects uppercase #P# separator", func(t *testing.T) {
		script := newMySQL80PartitionScript(
			[][]driver.Value{{"p0", "RANGE", "TO_DAYS(`created_at`)", nil}},
			[][]driver.Value{{"app/events#P#p0", int64(2001)}},
			nil,
		)
		conn := newScriptConn(t, script)
		if _, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrIdentity) {
			t.Fatalf("expected ErrIdentity for #P# on MySQL 8.0, got %v", err)
		}
	})
}

func TestMySQLPartitionExplainProofAndPruning(t *testing.T) {
	ctx := context.Background()
	var eng MySQLPartitionEngine

	t.Run("pruned partition allowed as empty", func(t *testing.T) {
		script := newMySQL80PartitionScript(
			[][]driver.Value{
				{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil},
				{"p2025Q2", "RANGE", "TO_DAYS(`created_at`)", nil},
			},
			[][]driver.Value{
				{"app/events#p#p2025q1", int64(1101)},
				{"app/events#p#p2025q2", int64(1102)},
			},
			func(q string) driver.Rows {
				if strings.Contains(q, "`p2025Q2`") {
					return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
						[]driver.Value{int64(1), "SIMPLE", nil, nil, nil, nil, nil, nil, nil, nil, nil, "no matching rows after partition pruning"},
					)
				}
				return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
					[]driver.Value{int64(1), "SIMPLE", "events", "p2025Q1", "range", "idx_ts", "idx_ts", "5", nil, int64(10), "100.00", "Using where; Using index"},
				)
			},
		)
		conn := newScriptConn(t, script)
		plan, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("expected pruned partition to succeed, got %v", err)
		}
		if plan.Count.Rows != 3 {
			t.Fatalf("expected count 3 from p2025Q1 only, got %d", plan.Count.Rows)
		}
	})

	t.Run("mysql80_pruned_partition_confirmed_unforced", func(t *testing.T) {
		var confirmCalls int
		script := newMySQL80PartitionScript(
			[][]driver.Value{
				{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil},
				{"p2025Q2", "RANGE", "TO_DAYS(`created_at`)", nil},
			},
			[][]driver.Value{
				{"app/events#p#p2025q1", int64(1101)},
				{"app/events#p#p2025q2", int64(1102)},
			},
			func(q string) driver.Rows {
				if strings.Contains(q, "`p2025Q2`") {
					if strings.Contains(q, "FORCE INDEX") {
						return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
							[]driver.Value{int64(1), "SIMPLE", "events", nil, "index", "idx_ts", "idx_ts", "5", nil, int64(1), "100.00", "Using where; Using index"},
						)
					}
					confirmCalls++
					return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
						[]driver.Value{int64(1), "SIMPLE", nil, nil, nil, nil, nil, nil, nil, nil, nil, "no matching row in const table"},
					)
				}
				return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
					[]driver.Value{int64(1), "SIMPLE", "events", "p2025Q1", "range", "idx_ts", "idx_ts", "5", nil, int64(10), "100.00", "Using where; Using index"},
				)
			},
		)
		conn := newScriptConn(t, script)
		plan, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("expected MySQL 8.0 pruned partition to succeed, got %v", err)
		}
		if plan.Count.Rows != 3 || confirmCalls != 2 {
			t.Fatalf("expected count=3 and confirmCalls=2 (select+count), got count=%d confirmCalls=%d", plan.Count.Rows, confirmCalls)
		}
	})

	for _, tc := range []struct {
		name            string
		forcedPossible  string
		unforcedCols    string
		unforcedRow     []driver.Value
		wantConfirmCall bool
	}{
		{
			name:            "mysql80_null_partition_unforced_range_rejected",
			forcedPossible:  "idx_ts",
			unforcedCols:    "id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
			unforcedRow:     []driver.Value{int64(1), "SIMPLE", "events", "p2025Q1", "range", "idx_ts", "idx_ts", "5", nil, int64(1), "100.00", "Using where; Using index"},
			wantConfirmCall: true,
		},
		{
			name:            "mysql80_null_partition_unforced_index_rejected",
			forcedPossible:  "idx_ts",
			unforcedCols:    "id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
			unforcedRow:     []driver.Value{int64(1), "SIMPLE", "events", nil, "index", "idx_ts", "idx_ts", "5", nil, int64(1), "100.00", "Using where; Using index"},
			wantConfirmCall: true,
		},
		{
			name:            "mysql80_null_partition_unforced_all_rejected",
			forcedPossible:  "idx_ts",
			unforcedCols:    "id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
			unforcedRow:     []driver.Value{int64(1), "SIMPLE", "events", "p2025Q1", "ALL", nil, nil, nil, nil, int64(10), "100.00", "Using where"},
			wantConfirmCall: true,
		},
		{
			name:            "mysql80_null_partition_unforced_missing_partitions_col_rejected",
			forcedPossible:  "idx_ts",
			unforcedCols:    "type,key,Extra",
			unforcedRow:     []driver.Value{nil, nil, "no matching row in const table"},
			wantConfirmCall: true,
		},
		{
			name:            "mysql80_null_partition_unbounded_index_rejected",
			forcedPossible:  "",
			unforcedCols:    "id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
			unforcedRow:     []driver.Value{int64(1), "SIMPLE", nil, nil, nil, nil, nil, nil, nil, nil, nil, "no matching row in const table"},
			wantConfirmCall: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var confirmCalls int
			script := newMySQL80PartitionScript(
				[][]driver.Value{{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil}},
				[][]driver.Value{{"app/events#p#p2025q1", int64(1101)}},
				func(q string) driver.Rows {
					if strings.Contains(q, "FORCE INDEX") {
						return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
							[]driver.Value{int64(1), "SIMPLE", "events", nil, "index", tc.forcedPossible, "idx_ts", "5", nil, int64(1), "100.00", "Using where; Using index"},
						)
					}
					confirmCalls++
					return mysqlRows(tc.unforcedCols, tc.unforcedRow)
				},
			)
			conn := newScriptConn(t, script)
			if _, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrCount) {
				t.Fatalf("expected ErrCount for %s, got %v", tc.name, err)
			}
			if (confirmCalls > 0) != tc.wantConfirmCall {
				t.Fatalf("%s: confirmCalls=%d wantConfirm=%t", tc.name, confirmCalls, tc.wantConfirmCall)
			}
		})
	}

	for _, tc := range []struct {
		name     string
		parts    string
		typ      string
		possible string
		key      string
		extra    string
	}{
		{"filesort", "p2025Q1", "range", "idx_ts", "idx_ts", "Using where; Using filesort"},
		{"temporary", "p2025Q1", "range", "idx_ts", "idx_ts", "Using temporary"},
		{"full_scan", "p2025Q1", "ALL", "idx_ts", "idx_ts", "Using where"},
		{"unbounded_index_scan", "p2025Q1", "index", "", "idx_ts", "Using where"},
		{"wrong_key", "p2025Q1", "range", "PRIMARY", "PRIMARY", "Using where"},
		{"multi_partition", "p2025Q1,p2025Q2", "range", "idx_ts", "idx_ts", "Using where"},
		{"wrong_partition", "p2025Q2", "range", "idx_ts", "idx_ts", "Using where"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := newMySQL80PartitionScript(
				[][]driver.Value{{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil}},
				[][]driver.Value{{"app/events#p#p2025q1", int64(1101)}},
				func(string) driver.Rows {
					return mysqlRows("id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,filtered,Extra",
						[]driver.Value{int64(1), "SIMPLE", "events", tc.parts, tc.typ, tc.possible, tc.key, "5", nil, int64(10), "100.00", tc.extra},
					)
				},
			)
			conn := newScriptConn(t, script)
			if _, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrCount) {
				t.Fatalf("expected ErrCount for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestMySQLPartitionTableIDDrift(t *testing.T) {
	ctx := context.Background()
	id2 := int64(1102)
	script := newMySQL80PartitionScript(
		[][]driver.Value{
			{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil},
			{"p2025Q2", "RANGE", "TO_DAYS(`created_at`)", nil},
		},
		nil,
		nil,
	)
	origQuery := script.query
	script.query = func(q string, a []driver.NamedValue) (driver.Rows, error) {
		if strings.Contains(q, "information_schema.INNODB_TABLES") {
			return mysqlRows("NAME,TABLE_ID",
				[]driver.Value{"app/events#p#p2025q1", int64(1101)},
				[]driver.Value{"app/events#p#p2025q2", id2},
			), nil
		}
		return origQuery(q, a)
	}
	conn := newScriptConn(t, script)
	var eng MySQLPartitionEngine
	plan, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	// Simulate TRUNCATE/REORGANIZE PARTITION changing p2025Q2 TABLE_ID.
	id2 = 9999
	if _, _, _, _, err := inspectPartitionIdentity(ctx, conn, plan.Spec.Target); !errors.Is(err, ErrIdentity) {
		t.Fatalf("expected ErrIdentity on TABLE_ID drift, got %v", err)
	}
}

func TestMySQLPartitionRejectsNonPrimaryKeyIndex(t *testing.T) {
	spec := partTestSpec()
	spec.KeyIndex = "PRIMARY"
	if err := validateSpecFor(spec, MySQLPartition); err != nil {
		t.Fatalf("expected PRIMARY KeyIndex to pass validateSpecFor, got %v", err)
	}
	spec.KeyIndex = "uk_biz_id"
	if err := validateSpecFor(spec, MySQLPartition); !errors.Is(err, ErrPlan) {
		t.Fatalf("expected ErrPlan for non-PRIMARY KeyIndex on MySQLPartition, got %v", err)
	}
	var eng MySQLPartitionEngine
	script := newMySQL80PartitionScript(
		[][]driver.Value{{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil}},
		[][]driver.Value{{"app/events#p#p2025q1", int64(1101)}},
		nil,
	)
	conn := newScriptConn(t, script)
	if _, err := eng.Plan(context.Background(), conn, spec, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrPlan) {
		t.Fatalf("expected Plan ErrPlan for non-PRIMARY KeyIndex on MySQLPartition, got %v", err)
	}
}

func TestMySQLPartitionPageKeysCompositeOR(t *testing.T) {
	ts1 := time.Date(2025, 12, 1, 10, 0, 0, 0, time.UTC)
	ts2 := time.Date(2025, 12, 2, 10, 0, 0, 0, time.UTC)
	p := MySQLPartitionPlan{
		Plan: Plan{
			Spec: partTestSpec(),
			Time: Column{Name: "created_at", SQLType: "datetime", Precision: 0},
			PK: []Column{
				{Name: "id", SQLType: "bigint"},
				{Name: "created_at", SQLType: "datetime", Precision: 0},
			},
		},
		TableIDs: map[string]int64{"p2025Q1": 1101},
	}
	c1 := Cursor{Partition: "p2025Q1", TimeUTC: ts1, Key: [][]byte{[]byte("1"), []byte("2025-12-01 10:00:00")}}
	c2 := Cursor{Partition: "p2025Q1", TimeUTC: ts2, Key: [][]byte{[]byte("2"), []byte("2025-12-02 10:00:00")}}
	clause, args, err := partitionPageKeys(p, "p2025Q1", []Cursor{c1})
	if err != nil || clause != "(`id`=? AND `created_at`=?)" || len(args) != 2 {
		t.Fatalf("single tuple: clause=%q args=%v err=%v", clause, args, err)
	}
	clause, args, err = partitionPageKeys(p, "p2025Q1", []Cursor{c1, c2})
	want := "((`id`=? AND `created_at`=?) OR (`id`=? AND `created_at`=?))"
	if err != nil || clause != want || len(args) != 4 || args[0] != int64(1) || args[1] != "2025-12-01 10:00:00" || args[2] != int64(2) || args[3] != "2025-12-02 10:00:00" {
		t.Fatalf("multi tuple: clause=%q args=%v err=%v", clause, args, err)
	}
}

func TestMySQLPartitionStopProofPolling(t *testing.T) {
	for _, tc := range []struct {
		basis, state string
		row          []driver.Value
		drift        bool
	}{
		{"writer_lock", "active", []driver.Value{1, 1, 0, 77, 0}, false},
		{"transaction", "active", []driver.Value{1, 1, 1, nil, 0}, false},
		{"unattributed_transaction", "inconclusive", []driver.Value{0, 1, 0, nil, 1}, false},
		{"connection_id_present", "inconclusive", []driver.Value{1, 1, 0, nil, 0}, true},
	} {
		t.Run(tc.basis, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*sessionTimeout)
			defer cancel()
			deadline, _ := ctx.Deadline()
			ids := [][]driver.Value{{"app/events#p#p2025q1", int64(901)}, {"app/events#p#p2025q2", int64(902)}}
			script := newMySQL80PartitionScript([][]driver.Value{
				{"p2025Q1", "RANGE", "TO_DAYS(created_at)", nil},
				{"p2025Q2", "RANGE", "TO_DAYS(created_at)", nil},
			}, ids, nil)
			conn := newScriptConn(t, script)
			prior := sessionPrior()
			old, _, _, _, err := inspectPartitionIdentity(ctx, conn, partTestTarget())
			if err != nil {
				t.Fatal(err)
			}
			old.ConnectionID, old.LockName = 77, "cleanup:events"
			prior.Writers = []Session{old}
			var principals, polls, parts, physical int
			query := script.query
			script.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case q == sessionStopSQL:
					polls++
					row := tc.row
					if polls == 4 {
						row = []driver.Value{0, 1, 0, nil, 0}
						if tc.drift {
							ids[1][1] = int64(903)
						}
					}
					return mysqlRows("present,self,transactions,owner,detached", row), nil
				case q == sessionIdentitySQL:
					principals++
				case q == mysqlPartitionsQuery:
					parts++
				case strings.Contains(q, "information_schema.INNODB_TABLES"):
					physical++
				}
				return query(q, args)
			}
			script.observeSQL = func(op context.Context, q string) {
				if end, ok := op.Deadline(); !ok || !end.Equal(deadline) {
					t.Errorf("observer budget changed for %q: %v", q, end)
				}
			}
			for round := 1; round <= 4; round++ {
				proof, err := (MySQLPartitionEngine{}).VerifyStopped(ctx, conn, prior)
				state, basis, scans := tc.state, tc.basis, 0
				if round == 4 {
					state, basis, scans = "stopped", "session_transaction_lock_absent", 1
					if tc.drift {
						state, basis = "inconclusive", "identity_changed"
					}
				}
				if proof.State != state || len(proof.Evidence) != 1 || proof.Evidence[0].State != state || proof.Evidence[0].Basis != basis || (state == "inconclusive" && !errors.Is(err, ErrStopProof)) || state != "inconclusive" && err != nil {
					t.Fatalf("round=%d proof=%+v err=%v", round, proof, err)
				}
				if polls != round || principals != 2*round || parts != scans || physical != scans {
					t.Fatalf("round=%d polls=%d principals=%d PARTITIONS=%d INNODB_TABLES=%d", round, polls, principals, parts, physical)
				}
			}
		})
	}
}
