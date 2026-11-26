package postgres

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Opt-in observations for the two qualification failures only. Buffer logs
// until cleanup so writing diagnostics cannot consume the timer's 250ms window.
// No SQL text, query payload, credentials or application identifiers are kept.
type pgDiagnostic struct {
	mu              sync.Mutex
	start           time.Time
	phase           string
	lines           []string
	dropped         int
	observerStarted bool
}

var pgDiagnostics sync.Map // *testing.T -> *pgDiagnostic; removed at cleanup

func pgDiagnosticFor(t *testing.T) *pgDiagnostic {
	if os.Getenv("DURABLETASK_PG_DIAGNOSTICS") != "true" {
		return nil
	}
	if t.Name() != "TestDurableTimerSurvivesBackendRestart" && t.Name() != "TestStressContinueAsNewRacesActivityCompletionsAndExternalDeliveries" {
		return nil
	}
	d := &pgDiagnostic{start: time.Now(), phase: "setup"}
	actual, loaded := pgDiagnostics.LoadOrStore(t, d)
	if loaded {
		return actual.(*pgDiagnostic)
	}
	t.Cleanup(func() {
		pgDiagnostics.Delete(t)
		d.mu.Lock()
		defer d.mu.Unlock()
		for i := range d.lines {
			t.Log(d.lines[(d.dropped+i)%len(d.lines)])
		}
		t.Logf("pgdiag dropped=%d", d.dropped)
	})
	return d
}

func (d *pgDiagnostic) record(format string, args ...any) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	line := fmt.Sprintf("pgdiag at=%s elapsed=%s phase=%s ", time.Now().UTC().Format(time.RFC3339Nano), time.Since(d.start), d.phase) + fmt.Sprintf(format, args...)
	if len(d.lines) == 512 {
		d.lines[d.dropped%len(d.lines)] = line
		d.dropped++
		return
	}
	d.lines = append(d.lines, line)
}

func pgDiagnosticPhase(t *testing.T, ctx context.Context, phase string) {
	d := pgDiagnosticFor(t)
	if d == nil {
		return
	}
	d.mu.Lock()
	d.phase = phase
	d.mu.Unlock()
	d.record("phase_start remaining=%s", pgDiagnosticRemaining(ctx))
}

func pgDiagnosticRemaining(ctx context.Context) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		return time.Until(deadline)
	}
	return -1
}

// Only call after an unexpected dequeue, so this observation cannot consume
// the horizon of a later assertion on the normal path.
func (d *pgDiagnostic) timerStored(ctx context.Context, be *postgresBackend) {
	if d == nil {
		return
	}
	var stored, databaseNow time.Time
	observe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err := be.db.QueryRow(observe, "SELECT VisibleTime, clock_timestamp() FROM NewEvents WHERE InstanceID=$1", durabilityInstanceID).Scan(&stored, &databaseNow)
	d.record("timer stored_visible_at=%s database_now=%s error_type=%T", stored.UTC().Format(time.RFC3339Nano), databaseNow.UTC().Format(time.RFC3339Nano), err)
}

type pgDiagnosticQueryKey struct{}
type pgDiagnosticQuery struct {
	start     time.Time
	remaining time.Duration
	label     string
	pid       uint32
	now       time.Time
}

func (d *pgDiagnostic) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	q := pgDiagnosticQuery{start: time.Now(), remaining: pgDiagnosticRemaining(ctx), pid: conn.PgConn().PID(), label: "other"}
	sql := strings.TrimSpace(data.SQL)
	switch {
	case strings.HasPrefix(sql, "UPDATE Instances SET LockedBy = $1, LockExpiration = $2"):
		q.label = "workflow_claim"
		if len(data.Args) == 4 {
			q.now, _ = data.Args[3].(time.Time)
		}
	case strings.HasPrefix(sql, "UPDATE NewEvents SET DequeueCount"):
		q.label = "workflow_events"
		if len(data.Args) == 3 {
			q.now, _ = data.Args[2].(time.Time)
		}
	case strings.EqualFold(sql, "commit"):
		q.label = "commit"
	case strings.HasPrefix(sql, "INSERT INTO Instances"):
		q.label = "insert_instance"
	case strings.HasPrefix(sql, "INSERT INTO NewEvents"):
		q.label = "insert_event"
	}
	return context.WithValue(ctx, pgDiagnosticQueryKey{}, q)
}

func (d *pgDiagnostic) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	q, ok := ctx.Value(pgDiagnosticQueryKey{}).(pgDiagnosticQuery)
	if !ok {
		return
	}
	duration := time.Since(q.start)
	if data.Err == nil && duration < 100*time.Millisecond && q.label != "workflow_claim" && q.label != "workflow_events" && !strings.HasPrefix(q.label, "insert_") {
		return
	}
	// Error text could contain query values; SQLSTATE is safe to retain.
	state := ""
	if sqlErr, ok := data.Err.(interface{ SQLState() string }); ok {
		state = sqlErr.SQLState()
	}
	d.record("query=%s pid=%d duration=%s remaining_start=%s remaining_end=%s sql_now=%s rows=%d error_type=%T sqlstate=%s ctx_error=%v", q.label, q.pid, duration, q.remaining, pgDiagnosticRemaining(ctx), q.now.UTC().Format(time.RFC3339Nano), data.CommandTag.RowsAffected(), data.Err, state, ctx.Err())
}

func configurePGDiagnostic(t *testing.T, opts *PostgresOptions) {
	d := pgDiagnosticFor(t)
	if d == nil {
		return
	}
	opts.PgOptions.ConnConfig.Tracer = d
	// Only the fixture's connections are observed, from a separate read-only
	// observer connection. No query text or SQL arguments are selected.
	name := fmt.Sprintf("dt-pgdiag-%d", os.Getpid())
	opts.PgOptions.ConnConfig.RuntimeParams["application_name"] = name
	d.mu.Lock()
	started := d.observerStarted
	d.observerStarted = true
	d.mu.Unlock()
	if started {
		return
	}
	cfg := opts.PgOptions.Copy()
	cfg.ConnConfig.Tracer = nil
	cfg.ConnConfig.RuntimeParams["application_name"] = name + "-observer"
	cfg.MaxConns = 1
	ctx, cancel := context.WithCancel(context.Background())
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		cancel()
		d.record("observer_setup error_type=%T", err)
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			attempt, stop := context.WithTimeout(ctx, 200*time.Millisecond)
			rows, err := pool.Query(attempt, "SELECT pid, COALESCE(wait_event_type,''), COALESCE(wait_event,'') FROM pg_stat_activity WHERE application_name=$1 AND state='active' AND wait_event IS NOT NULL", name)
			if err == nil {
				for rows.Next() {
					var pid uint32
					var kind, event string
					if err = rows.Scan(&pid, &kind, &event); err != nil {
						break
					}
					d.record("wait pid=%d kind=%s event=%s", pid, kind, event)
				}
				if err == nil {
					err = rows.Err()
				}
				rows.Close()
			}
			if err != nil && ctx.Err() == nil {
				d.record("observer_query error_type=%T", err)
			}
			stop()
		}
	}()
	t.Cleanup(func() { cancel(); <-done; pool.Close() })
}
