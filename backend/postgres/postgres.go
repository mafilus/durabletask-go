package postgres

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mafilus/durabletask-go/api"
	"github.com/mafilus/durabletask-go/api/helpers"
	"github.com/mafilus/durabletask-go/api/protos"
	"github.com/mafilus/durabletask-go/backend"
	"github.com/mafilus/durabletask-go/backend/local"
	"github.com/mafilus/durabletask-go/backend/runtimestate"
	"github.com/mafilus/durabletask-go/backend/runtimestate/dedup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	backoff "github.com/cenkalti/backoff/v4"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

var emptyString string = ""

var errNoWorkItems = errors.New("no work items were found")

// DefaultMaxConns is the initial PostgreSQL pool size. Increase it to match
// the expected worker concurrency and the database connection budget.
const DefaultMaxConns int32 = 16

type PostgresOptions struct {
	PgOptions           *pgxpool.Config
	WorkflowLockTimeout time.Duration
	ActivityLockTimeout time.Duration
}

type postgresBackend struct {
	db         postgresDB
	openDB     func(context.Context, *pgxpool.Config) (postgresDB, error)
	workerName string
	logger     backend.Logger
	options    *PostgresOptions
	*local.TasksBackend
}

type postgresDB interface {
	Begin(context.Context) (pgx.Tx, error)
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	Close()
}

func (be *postgresBackend) newLeaseToken() string {
	return be.workerName + "," + uuid.NewString()
}

// NewPostgresOptions creates a new options object for the postgres backend provider.
func NewPostgresOptions(host string, port uint16, database string, user string, password string) *PostgresOptions {
	conf, err := pgxpool.ParseConfig(fmt.Sprintf("postgresql://%s:%s@%s:%d/%s", user, password, host, port, database))
	if err != nil {
		panic(fmt.Errorf("failed to parse the postgres connection string: %w", err))
	}
	conf.ConnConfig.Config.ConnectTimeout = 2 * time.Minute
	conf.MaxConnLifetime = 2 * time.Minute
	conf.MaxConnIdleTime = 2 * time.Minute
	conf.MaxConns = DefaultMaxConns

	return &PostgresOptions{
		PgOptions:           conf,
		WorkflowLockTimeout: 2 * time.Minute,
		ActivityLockTimeout: 2 * time.Minute,
	}
}

// NewPostgresBackend creates a new postgres-based Backend object.
func NewPostgresBackend(opts *PostgresOptions, logger backend.Logger) backend.Backend {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	pid := os.Getpid()
	uuidStr := uuid.NewString()

	if opts == nil {
		opts = NewPostgresOptions("localhost", 5432, "postgres", "postgres", "postgres")
	}

	return &postgresBackend{
		db:           nil,
		openDB:       openPostgresDB,
		workerName:   fmt.Sprintf("%s,%d,%s", hostname, pid, uuidStr),
		options:      opts,
		logger:       logger,
		TasksBackend: local.NewTasksBackend(),
	}
}

func openPostgresDB(ctx context.Context, config *pgxpool.Config) (postgresDB, error) {
	return pgxpool.NewWithConfig(ctx, config)
}

func (be *postgresBackend) NextActivityWorkItem(ctx context.Context) (*backend.ActivityWorkItem, error) {
	b := backoff.WithContext(&backoff.ExponentialBackOff{
		InitialInterval:     50 * time.Millisecond,
		MaxInterval:         5 * time.Second,
		Multiplier:          1.05,
		RandomizationFactor: 0.05,
		Stop:                backoff.Stop,
		Clock:               backoff.SystemClock,
	}, ctx)
	b.Reset()

	for {
		wi, err := be.getActivityWorkItem(ctx)
		if err == nil {
			return wi, nil
		}

		if !errors.Is(err, errNoWorkItems) {
			return nil, err
		}

		t := time.NewTimer(b.NextBackOff())
		select {
		case <-t.C:
		case <-ctx.Done():
			if !t.Stop() {
				<-t.C
			}
			be.logger.Info("Activity: received cancellation signal")
			return nil, ctx.Err()
		}
	}
}

func (be *postgresBackend) NextWorkflowWorkItem(ctx context.Context) (*backend.WorkflowWorkItem, error) {
	b := backoff.WithContext(&backoff.ExponentialBackOff{
		InitialInterval:     50 * time.Millisecond,
		MaxInterval:         5 * time.Second,
		Multiplier:          1.05,
		RandomizationFactor: 0.05,
		Stop:                backoff.Stop,
		Clock:               backoff.SystemClock,
	}, ctx)
	b.Reset()

	for {
		wi, err := be.GetWorkflowWorkItem(ctx)
		if err == nil {
			return wi, nil
		}

		if !errors.Is(err, errNoWorkItems) {
			return nil, err
		}

		t := time.NewTimer(b.NextBackOff())
		select {
		case <-t.C:
		case <-ctx.Done():
			if !t.Stop() {
				<-t.C
			}
			be.logger.Info("Activity: received cancellation signal")
			return nil, ctx.Err()
		}
	}
}

func (be *postgresBackend) WatchWorkflowRuntimeStatus(ctx context.Context, id api.InstanceID, router *protos.TaskRouter, fn func(*backend.WorkflowMetadata) bool) error {
	if router.GetTargetAppID() != "" {
		return errors.New("postgres backend does not support cross-app workflow status watch")
	}
	b := backoff.ExponentialBackOff{
		InitialInterval:     100 * time.Millisecond,
		MaxInterval:         10 * time.Second,
		Multiplier:          1.5,
		RandomizationFactor: 0.05,
		Stop:                backoff.Stop,
		Clock:               backoff.SystemClock,
	}
	b.Reset()

	for {
		t := time.NewTimer(b.NextBackOff())

		select {
		case <-ctx.Done():
			if !t.Stop() {
				<-t.C
			}
			return ctx.Err()
		case <-t.C:
			meta, err := be.GetWorkflowMetadata(ctx, id, nil)
			if err != nil {
				return err
			}

			if fn(meta) {
				return nil
			}
		}
	}
}

// CreateTaskHub creates the postgres database and applies the schema
func (be *postgresBackend) CreateTaskHub(ctx context.Context) error {
	if err := be.OpenTaskHub(ctx); err != nil {
		return err
	}
	// Initialize database
	if _, err := be.db.Exec(ctx, schema); err != nil {
		be.db.Close()
		be.db = nil
		return fmt.Errorf("failed to initialize the database: %w", err)
	}
	return nil
}

// OpenTaskHub connects to a task hub provisioned separately without applying
// its schema. Service processes use this path to avoid implicit migrations.
func (be *postgresBackend) OpenTaskHub(ctx context.Context) error {
	if be.db != nil {
		return nil
	}
	openDB := be.openDB
	if openDB == nil {
		openDB = openPostgresDB
	}
	db, err := openDB(ctx, be.options.PgOptions)
	if err != nil {
		be.logger.Error("CreateTaskHub", "failed to create a new postgres pool", err)
		return fmt.Errorf("failed to create a new postgres pool: %w", err)
	}
	be.db = db
	return nil
}

func (be *postgresBackend) DeleteTaskHub(ctx context.Context) error {
	if be.db == nil {
		return nil
	}

	_, err := be.db.Exec(ctx, "DROP TABLE IF EXISTS Instances CASCADE")
	if err != nil {
		be.logger.Error("DeleteTaskHub", "failed to drop Instances table", err)
		return fmt.Errorf("failed to drop Instances table: %w", err)
	}
	_, err = be.db.Exec(ctx, "DROP TABLE IF EXISTS History CASCADE")
	if err != nil {
		be.logger.Error("DeleteTaskHub", "failed to drop History table", err)
		return fmt.Errorf("failed to drop History table: %w", err)
	}
	_, err = be.db.Exec(ctx, "DROP TABLE IF EXISTS NewEvents CASCADE")
	if err != nil {
		be.logger.Error("DeleteTaskHub", "failed to drop NewEvents table", err)
		return fmt.Errorf("failed to drop NewEvents table: %w", err)
	}
	_, err = be.db.Exec(ctx, "DROP TABLE IF EXISTS ExternalEventDeliveries CASCADE")
	if err != nil {
		be.logger.Error("DeleteTaskHub", "failed to drop ExternalEventDeliveries table", err)
		return fmt.Errorf("failed to drop ExternalEventDeliveries table: %w", err)
	}
	_, err = be.db.Exec(ctx, "DROP TABLE IF EXISTS NewTasks CASCADE")
	if err != nil {
		be.logger.Error("DeleteTaskHub", "failed to drop NewTasks table", err)
		return fmt.Errorf("failed to drop NewTasks table: %w", err)
	}

	be.db.Close()
	be.db = nil

	return nil
}

// AbandonWorkflowWorkItem implements backend.Backend
func (be *postgresBackend) AbandonWorkflowWorkItem(ctx context.Context, wi *backend.WorkflowWorkItem) error {
	if err := be.ensureDB(); err != nil {
		return err
	}

	tx, err := be.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var visibleTime *time.Time = nil
	if delay := wi.GetAbandonDelay(); delay > 0 {
		t := time.Now().UTC().Add(delay)
		visibleTime = &t
	}

	dbResult, err := tx.Exec(
		ctx,
		"UPDATE NewEvents SET LockedBy = NULL, VisibleTime = $1 WHERE InstanceID = $2 AND LockedBy = $3",
		visibleTime,
		string(wi.InstanceID),
		wi.LockedBy,
	)
	if err != nil {
		return fmt.Errorf("failed to update NewEvents table: %w", err)
	}

	rowsAffected := dbResult.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed get rows affected by UPDATE NewEvents statement: %w", err)
	} else if rowsAffected == 0 {
		return backend.ErrWorkItemLockLost
	}

	dbResult, err = tx.Exec(
		ctx,
		"UPDATE Instances SET LockedBy = NULL, LockExpiration = NULL WHERE InstanceID = $1 AND LockedBy = $2",
		string(wi.InstanceID),
		wi.LockedBy,
	)

	if err != nil {
		return fmt.Errorf("failed to update Instances table: %w", err)
	}

	rowsAffected = dbResult.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed get rows affected by UPDATE Instances statement: %w", err)
	} else if rowsAffected == 0 {
		return backend.ErrWorkItemLockLost
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// CompleteWorkflowWorkItem implements backend.Backend
func (be *postgresBackend) CompleteWorkflowWorkItem(ctx context.Context, wi *backend.WorkflowWorkItem) error {
	if err := be.ensureDB(); err != nil {
		return err
	}

	tx, err := be.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	now := time.Now().UTC()

	// Dynamically generate the UPDATE statement for the Instances table
	var sqlSB strings.Builder
	sqlSB.WriteString("UPDATE Instances SET ")

	sqlUpdateArgs := make([]interface{}, 0, 10)
	isCreated := false
	isCompleted := false

	currIndex := 1
	for _, e := range wi.State.GetNewEvents() {
		if es := e.GetExecutionStarted(); es != nil {
			if isCreated {
				// TODO: Log warning about duplicate start event
				continue
			}
			isCreated = true
			sqlSB.WriteString(fmt.Sprintf("CreatedTime = $%d, Input = $%d, ExecutionID = $%d, ", currIndex, currIndex+1, currIndex+2))
			currIndex += 3
			sqlUpdateArgs = append(sqlUpdateArgs, e.Timestamp.AsTime())
			sqlUpdateArgs = append(sqlUpdateArgs, es.Input.GetValue())
			sqlUpdateArgs = append(sqlUpdateArgs, es.GetWorkflowInstance().GetExecutionId().GetValue())
		} else if ec := e.GetExecutionCompleted(); ec != nil {
			if isCompleted {
				// TODO: Log warning about duplicate completion event
				continue
			}
			isCompleted = true
			sqlSB.WriteString(fmt.Sprintf("CompletedTime = $%d, Output = $%d, FailureDetails = $%d, ", currIndex, currIndex+1, currIndex+2))
			currIndex += 3
			sqlUpdateArgs = append(sqlUpdateArgs, now)
			sqlUpdateArgs = append(sqlUpdateArgs, ec.Result.GetValue())
			if ec.FailureDetails != nil {
				bytes, err := proto.Marshal(ec.FailureDetails)
				if err != nil {
					return fmt.Errorf("failed to marshal FailureDetails: %w", err)
				}
				sqlUpdateArgs = append(sqlUpdateArgs, &bytes)
			} else {
				sqlUpdateArgs = append(sqlUpdateArgs, nil)
			}
		}
		// TODO: Execution suspended & resumed
	}

	if wi.State.CustomStatus != nil {
		sqlSB.WriteString(fmt.Sprintf("CustomStatus = $%d, ", currIndex))
		currIndex++
		sqlUpdateArgs = append(sqlUpdateArgs, wi.State.CustomStatus.Value)
	}

	// TODO: Support for stickiness, which would extend the LockExpiration
	sqlSB.WriteString(fmt.Sprintf("RuntimeStatus = $%d, LastUpdatedTime = $%d, LockExpiration = NULL WHERE InstanceID = $%d AND LockedBy = $%d", currIndex, currIndex+1, currIndex+2, currIndex+3))
	currIndex += 4
	sqlUpdateArgs = append(sqlUpdateArgs, helpers.ToRuntimeStatusString(runtimestate.RuntimeStatus(wi.State)), now, string(wi.InstanceID), wi.LockedBy)

	result, err := tx.Exec(ctx, sqlSB.String(), sqlUpdateArgs...)
	if err != nil {
		return fmt.Errorf("failed to update Instances table: %w", err)
	}

	count := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get the number of rows affected by the Instance table update: %w", err)
	} else if count == 0 {
		return backend.ErrWorkItemLockLost
	}

	// If continue-as-new, delete all existing history
	if wi.State.GetContinuedAsNew() {
		if err := be.discardPreviousExecutionWork(ctx, tx, wi); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM History WHERE InstanceID = $1", string(wi.InstanceID)); err != nil {
			return fmt.Errorf("failed to delete from History table: %w", err)
		}
	}

	// Save new history events
	newHistoryCount := len(wi.State.GetNewEvents())
	if newHistoryCount > 0 {
		builder := strings.Builder{}
		builder.WriteString("INSERT INTO History (InstanceID, SequenceNumber, EventPayload) VALUES ")
		for i := 0; i < newHistoryCount; i++ {
			builder.WriteString(fmt.Sprintf("($%d, $%d, $%d)", 3*i+1, 3*i+2, 3*i+3))
			if i < newHistoryCount-1 {
				builder.WriteString(", ")
			}
		}
		query := builder.String()

		args := make([]interface{}, 0, newHistoryCount*3)
		nextSequenceNumber := len(wi.State.GetOldEvents())
		for _, e := range wi.State.GetNewEvents() {
			eventPayload, err := backend.MarshalHistoryEvent(e)
			if err != nil {
				return err
			}

			args = append(args, string(wi.InstanceID), nextSequenceNumber, eventPayload)
			nextSequenceNumber++
		}

		_, err = tx.Exec(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("failed to insert into the History table: %w", err)
		}
	}

	// Save outbound activity tasks
	newActivityCount := len(wi.State.GetPendingTasks())
	if newActivityCount > 0 {
		builder := strings.Builder{}
		builder.WriteString("INSERT INTO NewTasks (InstanceID, EventPayload) VALUES ")
		for i := 0; i < newActivityCount; i++ {
			builder.WriteString(fmt.Sprintf("($%d, $%d)", 2*i+1, 2*i+2))
			if i < newActivityCount-1 {
				builder.WriteString(", ")
			}
		}
		insertSql := builder.String()

		sqlInsertArgs := make([]interface{}, 0, newActivityCount*2)
		for _, e := range wi.State.GetPendingTasks() {
			eventPayload, err := backend.MarshalHistoryEvent(e)
			if err != nil {
				return err
			}

			sqlInsertArgs = append(sqlInsertArgs, string(wi.InstanceID), eventPayload)
		}

		_, err = tx.Exec(ctx, insertSql, sqlInsertArgs...)
		if err != nil {
			return fmt.Errorf("failed to insert into the NewTasks table: %w", err)
		}
	}

	// Save outbound workflow events
	newEventCount := len(wi.State.GetPendingTimers()) + len(wi.State.GetPendingMessages())
	for _, msg := range wi.State.GetPendingMessages() {
		if backend.IsChildResult(msg.HistoryEvent) {
			newEventCount--
		}
	}
	for _, msg := range wi.State.GetPendingMessages() {
		if !backend.IsChildResult(msg.HistoryEvent) {
			continue
		}
		generation, err := backend.ChildResultExecutionID(wi.State, msg.TargetInstanceId)
		if err != nil {
			return err
		}
		payload, err := backend.MarshalHistoryEvent(msg.HistoryEvent)
		if err != nil {
			return err
		}
		// Hold the destination row through commit. CAN/purge must happen
		// either before this comparison or after the queued result commits.
		var current string
		err = tx.QueryRow(ctx, "SELECT ExecutionID FROM Instances WHERE InstanceID=$1 FOR UPDATE", msg.TargetInstanceId).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if err := be.validateChildDestination(ctx, tx, msg.TargetInstanceId, current); err != nil {
			return err
		}
		if current != generation {
			continue
		}
		if _, err := tx.Exec(ctx, "INSERT INTO NewEvents (InstanceID,EventPayload,ExecutionID) VALUES ($1,$2,$3)", msg.TargetInstanceId, payload, generation); err != nil {
			return err
		}
	}
	if newEventCount > 0 {
		builder := strings.Builder{}
		builder.WriteString("INSERT INTO NewEvents (InstanceID, EventPayload, VisibleTime) VALUES ")
		for i := 0; i < newEventCount; i++ {
			builder.WriteString(fmt.Sprintf("($%d, $%d, $%d)", 3*i+1, 3*i+2, 3*i+3))
			if i < newEventCount-1 {
				builder.WriteString(", ")
			}
		}
		insertSql := builder.String()

		sqlInsertArgs := make([]interface{}, 0, newEventCount*3)
		for _, e := range wi.State.GetPendingTimers() {
			eventPayload, err := backend.MarshalHistoryEvent(e)
			if err != nil {
				return err
			}

			visibileTime := e.GetTimerFired().GetFireAt().AsTime()
			sqlInsertArgs = append(sqlInsertArgs, string(wi.InstanceID), eventPayload, visibileTime)
		}

		for _, msg := range wi.State.GetPendingMessages() {
			if backend.IsChildResult(msg.HistoryEvent) {
				continue
			}
			if es := msg.HistoryEvent.GetExecutionStarted(); es != nil {
				// Need to insert a new row into the DB
				if _, err := be.createWorkflowInstanceInternal(ctx, msg.HistoryEvent, tx); err != nil {
					if errors.Is(err, runtimestate.ErrDuplicateEvent) || errors.Is(err, api.ErrDuplicateInstance) {
						// Clean up existing instance and retry
						if cleanupErr := be.cleanupWorkflowStateInternal(ctx, tx, api.InstanceID(es.WorkflowInstance.InstanceId), true); cleanupErr != nil {
							if es.GetParentInstance() != nil {
								return fmt.Errorf("child instance collision: %w", err)
							}
							be.logger.Warnf(
								"%v: dropping child workflow creation event because an instance with the target ID (%v) already exists.",
								wi.InstanceID,
								es.WorkflowInstance.InstanceId)
						} else if _, retryErr := be.createWorkflowInstanceInternal(ctx, msg.HistoryEvent, tx); retryErr != nil {
							if es.GetParentInstance() != nil {
								return retryErr
							}
							be.logger.Warnf(
								"%v: dropping child workflow creation event because an instance with the target ID (%v) already exists.",
								wi.InstanceID,
								es.WorkflowInstance.InstanceId)
						}
					} else {
						return err
					}
				}
			}

			eventPayload, err := backend.MarshalHistoryEvent(msg.HistoryEvent)
			if err != nil {
				return err
			}

			var visibleTime *time.Time
			if ts := msg.HistoryEvent.GetExecutionStarted().GetScheduledStartTimestamp(); ts != nil {
				startTime := ts.AsTime()
				visibleTime = &startTime
			}
			sqlInsertArgs = append(sqlInsertArgs, msg.TargetInstanceId, eventPayload, visibleTime)
		}

		_, err = tx.Exec(ctx, insertSql, sqlInsertArgs...)
		if err != nil {
			return fmt.Errorf("failed to insert into the NewEvents table: %w", err)
		}
	}

	// Delete inbound events
	dbResult, err := tx.Exec(
		ctx,
		"DELETE FROM NewEvents WHERE InstanceID = $1 AND LockedBy = $2",
		string(wi.InstanceID),
		wi.LockedBy,
	)
	if err != nil {
		return fmt.Errorf("failed to delete from NewEvents table: %w", err)
	}

	rowsAffected := dbResult.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed get rows affected by delete statement: %w", err)
	} else if rowsAffected == 0 {
		return backend.ErrWorkItemLockLost
	}

	if err != nil {
		return fmt.Errorf("failed to delete from the NewEvents table: %w", err)
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	afterWorkflowCompletionCommit()

	return nil
}

func (be *postgresBackend) validateChildDestination(ctx context.Context, tx pgx.Tx, instanceID, executionID string) error {
	rows, err := tx.Query(ctx, "SELECT EventPayload FROM History WHERE InstanceID=$1 ORDER BY SequenceNumber", instanceID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return err
		}
		e, err := backend.UnmarshalHistoryEvent(payload)
		if err != nil {
			return err
		}
		if start := e.GetExecutionStarted(); start != nil {
			if start.GetWorkflowInstance().GetExecutionId().GetValue() != executionID {
				return fmt.Errorf("%w: parent instance and committed history disagree", backend.ErrChildExecutionProvenanceRequired)
			}
			return nil
		}
	}
	return rows.Err()
}

// Taking the task rows before reading results fences concurrent completions:
// those already committing finish first; later completions lose their lease.
// External events remain queued across ContinueAsNew. The current inbound
// batch remains owned until CompleteWorkflowWorkItem acknowledges it.
func (be *postgresBackend) discardPreviousExecutionWork(ctx context.Context, tx pgx.Tx, wi *backend.WorkflowWorkItem) error {
	if _, err := tx.Exec(ctx, "DELETE FROM NewTasks WHERE InstanceID = $1", string(wi.InstanceID)); err != nil {
		return fmt.Errorf("failed to retire previous execution activities: %w", err)
	}
	rows, err := tx.Query(ctx, "SELECT SequenceNumber, EventPayload FROM NewEvents WHERE InstanceID = $1 AND (LockedBy IS NULL OR LockedBy <> $2)", string(wi.InstanceID), wi.LockedBy)
	if err != nil {
		return fmt.Errorf("failed to read previous execution events: %w", err)
	}
	defer rows.Close()
	var obsolete []int64
	for rows.Next() {
		var sequence int64
		var payload []byte
		if err := rows.Scan(&sequence, &payload); err != nil {
			return fmt.Errorf("failed to read previous execution event: %w", err)
		}
		event, err := backend.UnmarshalHistoryEvent(payload)
		if err != nil {
			return err
		}
		if _, _, scoped := dedup.Of(event); scoped {
			obsolete = append(obsolete, sequence)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to finish reading previous execution events: %w", err)
	}
	for _, sequence := range obsolete {
		if _, err := tx.Exec(ctx, "DELETE FROM NewEvents WHERE SequenceNumber = $1", sequence); err != nil {
			return fmt.Errorf("failed to retire previous execution event: %w", err)
		}
	}
	return nil
}

// CreateWorkflowInstance implements backend.Backend
func (be *postgresBackend) CreateWorkflowInstance(ctx context.Context, req *backend.CreateWorkflowInstanceRequest) error {
	if err := be.ensureDB(); err != nil {
		return err
	}

	e := req.GetStartEvent()

	tx, err := be.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var instanceID string
	if instanceID, err = be.createWorkflowInstanceInternal(ctx, e, tx); errors.Is(err, api.ErrIgnoreInstance) {
		// choose to ignore, do nothing
		return nil
	} else if err != nil {
		return err
	}

	eventPayload, err := backend.MarshalHistoryEvent(e)
	if err != nil {
		return err
	}

	// Honour ScheduledStartTimestamp by deferring the start event's
	// visibility. NULL VisibleTime means immediately visible.
	var visibleTime any
	if ts := e.GetExecutionStarted().GetScheduledStartTimestamp(); ts != nil {
		visibleTime = ts.AsTime()
	}

	_, err = tx.Exec(
		ctx,
		`INSERT INTO NewEvents (InstanceID, EventPayload, VisibleTime) VALUES ($1, $2, $3)`,
		instanceID,
		eventPayload,
		visibleTime,
	)

	if err != nil {
		return fmt.Errorf("failed to insert row into NewEvents table: %w", err)
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to create workflow: %w", err)
	}

	return nil
}

func (be *postgresBackend) createWorkflowInstanceInternal(ctx context.Context, e *backend.HistoryEvent, tx pgx.Tx) (string, error) {
	if e == nil {
		return "", errors.New("HistoryEvent must be non-nil")
	} else if e.Timestamp == nil {
		return "", errors.New("HistoryEvent must have a non-nil timestamp")
	}

	startEvent := e.GetExecutionStarted()
	if startEvent == nil {
		return "", errors.New("HistoryEvent must be an ExecutionStartedEvent")
	}
	instanceID := startEvent.WorkflowInstance.InstanceId

	rows, err := insertOrIgnoreInstanceTableInternal(ctx, tx, e, startEvent)
	if err != nil {
		return "", err
	}

	// instance with same ID already exists
	if rows <= 0 {
		return instanceID, api.ErrDuplicateInstance
	}
	return instanceID, nil
}

func insertOrIgnoreInstanceTableInternal(ctx context.Context, tx pgx.Tx, e *backend.HistoryEvent, startEvent *protos.ExecutionStartedEvent) (int64, error) {
	res, err := tx.Exec(
		ctx,
		`INSERT INTO Instances (
			Name,
			Version,
			InstanceID,
			ExecutionID,
			Input,
			RuntimeStatus,
			CreatedTime
		) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING`,
		startEvent.Name,
		startEvent.Version.GetValue(),
		startEvent.WorkflowInstance.InstanceId,
		startEvent.WorkflowInstance.ExecutionId.GetValue(),
		startEvent.Input.GetValue(),
		"PENDING",
		e.Timestamp.AsTime(),
	)
	if err != nil {
		return -1, fmt.Errorf("failed to insert into Instances table: %w", err)
	}

	rows := res.RowsAffected()
	if err != nil {
		return -1, fmt.Errorf("failed to count the rows affected: %w", err)
	}
	return rows, nil
}

func isStatusMatch(statuses []protos.OrchestrationStatus, runtimeStatus protos.OrchestrationStatus) bool {
	for _, status := range statuses {
		if status == runtimeStatus {
			return true
		}
	}
	return false
}

func (be *postgresBackend) cleanupWorkflowStateInternal(ctx context.Context, tx pgx.Tx, id api.InstanceID, requireCompleted bool) error {
	row := tx.QueryRow(ctx, "SELECT 1 FROM Instances WHERE InstanceID = $1", string(id))
	var unused int
	if err := row.Scan(&unused); errors.Is(err, pgx.ErrNoRows) {
		return api.ErrInstanceNotFound
	} else if err != nil {
		return fmt.Errorf("failed to scan instance existence: %w", err)
	}

	if requireCompleted {
		// purge workflow in ['COMPLETED', 'FAILED', 'TERMINATED']
		dbResult, err := tx.Exec(ctx, "DELETE FROM Instances WHERE InstanceID = $1 AND RuntimeStatus IN ('COMPLETED', 'FAILED', 'TERMINATED')", string(id))
		if err != nil {
			return fmt.Errorf("failed to delete from the Instances table: %w", err)
		}

		rowsAffected := dbResult.RowsAffected()
		if err != nil {
			return fmt.Errorf("failed to get rows affected in Instances delete operation: %w", err)
		}
		if rowsAffected == 0 {
			return api.ErrNotCompleted
		}
	} else {
		// clean up workflow in all RuntimeStatus
		_, err := tx.Exec(ctx, "DELETE FROM Instances WHERE InstanceID = $1", string(id))
		if err != nil {
			return fmt.Errorf("failed to delete from the Instances table: %w", err)
		}
	}

	_, err := tx.Exec(ctx, "DELETE FROM History WHERE InstanceID = $1", string(id))
	if err != nil {
		return fmt.Errorf("failed to delete from History table: %w", err)
	}

	_, err = tx.Exec(ctx, "DELETE FROM NewEvents WHERE InstanceID = $1", string(id))
	if err != nil {
		return fmt.Errorf("failed to delete from NewEvents table: %w", err)
	}

	_, err = tx.Exec(ctx, "DELETE FROM ExternalEventDeliveries WHERE InstanceID = $1", string(id))
	if err != nil {
		return fmt.Errorf("failed to delete from ExternalEventDeliveries table: %w", err)
	}

	_, err = tx.Exec(ctx, "DELETE FROM NewTasks WHERE InstanceID = $1", string(id))
	if err != nil {
		return fmt.Errorf("failed to delete from NewTasks table: %w", err)
	}
	return nil
}

func (be *postgresBackend) AddNewWorkflowEvent(ctx context.Context, iid api.InstanceID, e *backend.HistoryEvent) error {
	if backend.IsChildResult(e) {
		return backend.ErrChildExecutionProvenanceRequired
	}
	if e == nil {
		return errors.New("HistoryEvent must be non-nil")
	} else if e.Timestamp == nil {
		return errors.New("HistoryEvent must have a non-nil timestamp")
	}

	eventPayload, err := backend.MarshalHistoryEvent(e)
	if err != nil {
		return err
	}

	_, err = be.db.Exec(
		ctx,
		`INSERT INTO NewEvents (InstanceID, EventPayload) VALUES ($1, $2)`,
		string(iid),
		eventPayload,
	)

	if err != nil {
		return fmt.Errorf("failed to insert row into NewEvents table: %w", err)
	}

	return nil
}

// AddNewWorkflowEventWithExternalDelivery atomically records an external
// delivery receipt and enqueues its event. A duplicate receipt is success and
// deliberately does not enqueue another event.
func (be *postgresBackend) AddNewWorkflowEventWithExternalDelivery(ctx context.Context, iid api.InstanceID, eventName, deliveryID string, e *backend.HistoryEvent) error {
	if backend.IsChildResult(e) {
		return backend.ErrChildExecutionProvenanceRequired
	}
	if e == nil {
		return errors.New("HistoryEvent must be non-nil")
	} else if e.Timestamp == nil {
		return errors.New("HistoryEvent must have a non-nil timestamp")
	}

	eventPayload, err := backend.MarshalHistoryEvent(e)
	if err != nil {
		return err
	}
	tx, err := be.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin external delivery transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	result, err := tx.Exec(ctx,
		`INSERT INTO ExternalEventDeliveries (InstanceID, EventName, DeliveryID) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		string(iid), eventName, deliveryID)
	if err != nil {
		return fmt.Errorf("failed to record external delivery: %w", err)
	}
	if result.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit duplicate external delivery: %w", err)
		}
		return nil
	}
	if _, err := tx.Exec(ctx, `INSERT INTO NewEvents (InstanceID, EventPayload) VALUES ($1, $2)`, string(iid), eventPayload); err != nil {
		return fmt.Errorf("failed to insert row into NewEvents table: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit external delivery transaction: %w", err)
	}
	return nil
}

// GetWorkflowMetadata implements backend.Backend
func (be *postgresBackend) GetWorkflowMetadata(ctx context.Context, iid api.InstanceID, router *protos.TaskRouter) (*backend.WorkflowMetadata, error) {
	if router.GetTargetAppID() != "" {
		return nil, errors.New("postgres backend does not support cross-app workflow metadata reads")
	}
	if err := be.ensureDB(); err != nil {
		return nil, err
	}

	row := be.db.QueryRow(
		ctx,
		`SELECT InstanceID, Name, RuntimeStatus, CreatedTime, LastUpdatedTime, Input, Output, CustomStatus, FailureDetails, Version
		FROM Instances WHERE InstanceID = $1`,
		string(iid),
	)

	var instanceID *string
	var name *string
	var runtimeStatus *string
	var createdAt *time.Time
	var lastUpdatedAt *time.Time
	var input *string
	var output *string
	var customStatus *string
	var failureDetails *protos.TaskFailureDetails
	var version *string

	var failureDetailsPayload []byte
	err := row.Scan(&instanceID, &name, &runtimeStatus, &createdAt, &lastUpdatedAt, &input, &output, &customStatus, &failureDetailsPayload, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, api.ErrInstanceNotFound
	} else if err != nil {
		return nil, fmt.Errorf("failed to scan the Instances table result: %w", err)
	}

	if input == nil {
		input = &emptyString
	}

	if output == nil {
		output = &emptyString
	}

	if customStatus == nil {
		customStatus = &emptyString
	}

	if len(failureDetailsPayload) > 0 {
		failureDetails = new(protos.TaskFailureDetails)
		if err := proto.Unmarshal(failureDetailsPayload, failureDetails); err != nil {
			return nil, fmt.Errorf("failed to unmarshal failure details: %w", err)
		}
	}

	var inputw *wrapperspb.StringValue
	var outputw *wrapperspb.StringValue
	var customStatusw *wrapperspb.StringValue
	var versionw *wrapperspb.StringValue

	if input != nil {
		inputw = wrapperspb.String(*input)
	}
	if output != nil {
		outputw = wrapperspb.String(*output)
	}
	if customStatus != nil {
		customStatusw = wrapperspb.String(*customStatus)
	}
	if version != nil {
		versionw = wrapperspb.String(*version)
	}

	startedAt, err := be.getStartedAt(ctx, iid)
	if err != nil {
		return nil, err
	}

	startEvent, err := be.getStartEvent(ctx, iid)
	if err != nil {
		return nil, err
	}

	var parentInstanceID string
	var parentAppIDw *wrapperspb.StringValue
	if parent := startEvent.GetParentInstance(); parent != nil {
		parentInstanceID = parent.GetWorkflowInstance().GetInstanceId()
		if appID := parent.GetAppID(); appID != "" {
			parentAppIDw = wrapperspb.String(appID)
		}
	}

	return &backend.WorkflowMetadata{
		InstanceId:       string(iid),
		Name:             *name,
		RuntimeStatus:    helpers.FromRuntimeStatusString(*runtimeStatus),
		CreatedAt:        timestamppb.New(*createdAt),
		LastUpdatedAt:    timestamppb.New(*lastUpdatedAt),
		Input:            inputw,
		Output:           outputw,
		CustomStatus:     customStatusw,
		FailureDetails:   failureDetails,
		Version:          versionw,
		ParentInstanceId: parentInstanceID,
		ParentAppId:      parentAppIDw,
		StartedAt:        startedAt,
	}, nil
}

// getStartEvent loads the ExecutionStarted event for an instance, or nil
// if the workflow has not yet been picked up by a worker.
//
// In History, row 0 is the WorkflowStartedEvent injected by the engine in
// workflowProcessor.applyWorkItem; the ExecutionStartedEvent sits at row 1.
func (be *postgresBackend) getStartEvent(ctx context.Context, iid api.InstanceID) (*protos.ExecutionStartedEvent, error) {
	var payload []byte
	err := be.db.QueryRow(
		ctx,
		"SELECT EventPayload FROM History WHERE InstanceID = $1 ORDER BY SequenceNumber ASC LIMIT 1 OFFSET 1",
		iid,
	).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query ExecutionStarted history event: %w", err)
	}

	e, err := backend.UnmarshalHistoryEvent(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal start event: %w", err)
	}
	return e.GetExecutionStarted(), nil
}

// getStartedAt returns the timestamp of the first history event for the
// instance, or nil if the workflow has not yet been picked up by a worker
// (History is empty).
//
// In History, row 0 is the WorkflowStartedEvent injected by the engine in
// workflowProcessor.applyWorkItem; its Timestamp is the moment the worker
// first picked the workflow up — distinct from the ExecutionStartedEvent's
// creation timestamp.
func (be *postgresBackend) getStartedAt(ctx context.Context, iid api.InstanceID) (*timestamppb.Timestamp, error) {
	var payload []byte
	err := be.db.QueryRow(
		ctx,
		"SELECT EventPayload FROM History WHERE InstanceID = $1 ORDER BY SequenceNumber ASC LIMIT 1",
		iid,
	).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query first history event: %w", err)
	}
	e, err := backend.UnmarshalHistoryEvent(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal first history event: %w", err)
	}
	return e.GetTimestamp(), nil
}

// GetWorkflowRuntimeState implements backend.Backend
func (be *postgresBackend) GetWorkflowRuntimeState(ctx context.Context, wi *backend.WorkflowWorkItem) (*backend.WorkflowRuntimeState, error) {
	if err := be.ensureDB(); err != nil {
		return nil, err
	}

	resp, err := be.GetInstanceHistory(ctx, &backend.GetInstanceHistoryRequest{
		InstanceId: wi.InstanceID.String(),
	})
	if err != nil {
		return nil, err
	}

	state := runtimestate.NewWorkflowRuntimeState(string(wi.InstanceID), nil, resp.GetEvents())
	return state, nil
}

func (be *postgresBackend) GetInstanceHistory(ctx context.Context, wi *backend.GetInstanceHistoryRequest) (*backend.GetInstanceHistoryResponse, error) {
	if err := be.ensureDB(); err != nil {
		return nil, err
	}

	rows, err := be.db.Query(
		ctx,
		"SELECT EventPayload FROM History WHERE InstanceID = $1 ORDER BY SequenceNumber ASC",
		string(wi.InstanceId),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := make([]*protos.HistoryEvent, 0, 50)
	for rows.Next() {
		var eventPayload []byte
		if err := rows.Scan(&eventPayload); err != nil {
			return nil, fmt.Errorf("failed to read history event: %w", err)
		}

		e, err := backend.UnmarshalHistoryEvent(eventPayload)
		if err != nil {
			return nil, err
		}

		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to finish reading history events: %w", err)
	}

	return &backend.GetInstanceHistoryResponse{
		Events: events,
	}, nil
}

func (be *postgresBackend) ListInstanceIDs(ctx context.Context, wi *backend.ListInstanceIDsRequest) (*backend.ListInstanceIDsResponse, error) {
	if err := be.ensureDB(); err != nil {
		return nil, err
	}

	rows, err := be.db.Query(ctx, "SELECT InstanceID FROM Instances ORDER BY SequenceNumber ASC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	ids := make([]string, 0, 50)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to read instance ID: %w", err)
		}

		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to finish reading instance IDs: %w", err)
	}

	return &backend.ListInstanceIDsResponse{
		InstanceIds: ids,
	}, nil
}

// GetWorkflowWorkItem implements backend.Backend
func (be *postgresBackend) GetWorkflowWorkItem(ctx context.Context) (*backend.WorkflowWorkItem, error) {
	if err := be.ensureDB(); err != nil {
		return nil, err
	}

	tx, err := be.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	now := time.Now().UTC()
	newLockExpiration := now.Add(be.options.WorkflowLockTimeout)
	leaseToken := be.newLeaseToken()

	// Place a lock on a workflow instance that has new events that are ready to be executed.
	row := tx.QueryRow(
		ctx,
		`UPDATE Instances SET LockedBy = $1, LockExpiration = $2
		WHERE SequenceNumber = (
			SELECT SequenceNumber FROM Instances I
			WHERE (I.LockExpiration IS NULL OR I.LockExpiration < $3) AND EXISTS (
				SELECT 1 FROM NewEvents E
				WHERE E.InstanceID = I.InstanceID AND (E.VisibleTime IS NULL OR E.VisibleTime < $4)
			)
			ORDER BY I.SequenceNumber ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		) RETURNING InstanceID, ExecutionID`,
		leaseToken,        // LockedBy for Instances table
		newLockExpiration, // Updated LockExpiration for Instances table
		now,               // LockExpiration for Instances table
		now,               // VisibleTime for NewEvents table
	)

	var instanceID, executionID string
	if err := row.Scan(&instanceID, &executionID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// No new events to process
			return nil, errNoWorkItems
		}

		return nil, fmt.Errorf("failed to scan the workflow work-item: %w", err)
	}

	// TODO: Get all the unprocessed events associated with the locked instance
	events, err := tx.Query(
		ctx,
		`UPDATE NewEvents SET DequeueCount = DequeueCount + 1, LockedBy = $1 WHERE SequenceNumber IN (
			SELECT SequenceNumber FROM NewEvents
			WHERE InstanceID = $2 AND (VisibleTime IS NULL OR VisibleTime <= $3)
			ORDER BY SequenceNumber ASC
			LIMIT 1000
		)
		RETURNING SequenceNumber, EventPayload, DequeueCount, ExecutionID`,
		leaseToken,
		instanceID,
		now,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query for workflow work-items: %w", err)
	}
	defer events.Close()

	maxDequeueCount := int32(0)

	type dequeuedEvent struct {
		sequenceNumber int64
		event          *protos.HistoryEvent
	}
	dequeuedEvents := make([]dequeuedEvent, 0, 10)
	var staleChildren []int64
	hasChild := false
	for events.Next() {
		var sequenceNumber int64
		var eventPayload []byte
		var dequeueCount int32
		var generation *string
		if err := events.Scan(&sequenceNumber, &eventPayload, &dequeueCount, &generation); err != nil {
			return nil, fmt.Errorf("failed to read history event: %w", err)
		}

		if dequeueCount > maxDequeueCount {
			maxDequeueCount = dequeueCount
		}

		e, err := backend.UnmarshalHistoryEvent(eventPayload)
		if err != nil {
			return nil, err
		}

		if backend.IsChildResult(e) {
			hasChild = true
			if generation == nil || *generation == "" {
				return nil, backend.ErrChildExecutionProvenanceRequired
			}
			if *generation != executionID {
				staleChildren = append(staleChildren, sequenceNumber)
				continue
			}
		}
		dequeuedEvents = append(dequeuedEvents, dequeuedEvent{sequenceNumber: sequenceNumber, event: e})
	}
	events.Close()
	if err := events.Err(); err != nil {
		return nil, fmt.Errorf("failed to finish reading workflow work-items: %w", err)
	}
	if hasChild {
		if err := be.validateChildDestination(ctx, tx, instanceID, executionID); err != nil {
			return nil, err
		}
	}
	for _, sequence := range staleChildren {
		if _, err := tx.Exec(ctx, "DELETE FROM NewEvents WHERE InstanceID=$1 AND SequenceNumber=$2 AND LockedBy=$3", instanceID, sequence, leaseToken); err != nil {
			return nil, err
		}
	}
	if len(dequeuedEvents) == 0 {
		if _, err := tx.Exec(ctx, "UPDATE Instances SET LockedBy=NULL, LockExpiration=NULL WHERE InstanceID=$1 AND LockedBy=$2", instanceID, leaseToken); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		return nil, errNoWorkItems
	}
	sort.Slice(dequeuedEvents, func(i, j int) bool {
		return dequeuedEvents[i].sequenceNumber < dequeuedEvents[j].sequenceNumber
	})

	newEvents := make([]*protos.HistoryEvent, 0, len(dequeuedEvents))
	for _, event := range dequeuedEvents {
		newEvents = append(newEvents, event.event)
	}

	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to update workflow work-item: %w", err)
	}

	wi := &backend.WorkflowWorkItem{
		InstanceID: api.InstanceID(instanceID),
		NewEvents:  newEvents,
		LockedBy:   leaseToken,
		RetryCount: maxDequeueCount - 1,
	}

	return wi, nil
}

func (be *postgresBackend) getActivityWorkItem(ctx context.Context) (*backend.ActivityWorkItem, error) {
	if err := be.ensureDB(); err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	newLockExpiration := now.Add(be.options.ActivityLockTimeout)
	leaseToken := be.newLeaseToken()

	row := be.db.QueryRow(
		ctx,
		`UPDATE NewTasks SET LockedBy = $1, LockExpiration = $2, DequeueCount = DequeueCount + 1
		WHERE SequenceNumber = (
			SELECT SequenceNumber FROM NewTasks T
			WHERE T.LockExpiration IS NULL OR T.LockExpiration < $3
			ORDER BY T.SequenceNumber ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		) RETURNING SequenceNumber, InstanceID, EventPayload`,
		leaseToken,
		newLockExpiration,
		now,
	)

	var sequenceNumber int64
	var instanceID string
	var eventPayload []byte

	if err := row.Scan(&sequenceNumber, &instanceID, &eventPayload); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// No new activity tasks to process
			return nil, errNoWorkItems
		}

		return nil, fmt.Errorf("failed to scan the activity work-item: %w", err)
	}

	e, err := backend.UnmarshalHistoryEvent(eventPayload)
	if err != nil {
		return nil, err
	}

	wi := &backend.ActivityWorkItem{
		SequenceNumber: sequenceNumber,
		InstanceID:     api.InstanceID(instanceID),
		NewEvent:       e,
		LockedBy:       leaseToken,
	}
	return wi, nil
}

func (be *postgresBackend) CompleteActivityWorkItem(ctx context.Context, wi *backend.ActivityWorkItem) error {
	if err := be.ensureDB(); err != nil {
		return err
	}

	tx, err := be.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	bytes, err := backend.MarshalHistoryEvent(wi.Result)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, "INSERT INTO NewEvents (InstanceID, EventPayload) VALUES ($1, $2)", string(wi.InstanceID), bytes)
	if err != nil {
		return fmt.Errorf("failed to insert into NewEvents table: %w", err)
	}

	dbResult, err := tx.Exec(ctx, "DELETE FROM NewTasks WHERE SequenceNumber = $1 AND LockedBy = $2", wi.SequenceNumber, wi.LockedBy)
	if err != nil {
		return fmt.Errorf("failed to delete from NewTasks table: %w", err)
	}

	rowsAffected := dbResult.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed get rows affected by delete statement: %w", err)
	} else if rowsAffected == 0 {
		return backend.ErrWorkItemLockLost
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

func (be *postgresBackend) AbandonActivityWorkItem(ctx context.Context, wi *backend.ActivityWorkItem) error {
	if err := be.ensureDB(); err != nil {
		return err
	}

	dbResult, err := be.db.Exec(
		ctx,
		"UPDATE NewTasks SET LockedBy = NULL, LockExpiration = NULL WHERE SequenceNumber = $1 AND LockedBy = $2",
		wi.SequenceNumber,
		wi.LockedBy,
	)
	if err != nil {
		return fmt.Errorf("failed to update the NewTasks table for abandon: %w", err)
	}

	rowsAffected := dbResult.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed get rows affected by update statement for abandon: %w", err)
	} else if rowsAffected == 0 {
		return backend.ErrWorkItemLockLost
	}

	return nil
}

// PurgeWorkflowState implements backend.Backend.
//
// Postgres does not model cross-app routing — a foreign router from a
// recursive purge driver indicates a configuration mismatch. Return an error
// in that case so the caller fails loudly.
func (be *postgresBackend) PurgeWorkflowState(ctx context.Context, id api.InstanceID, router *protos.TaskRouter, recursive bool, force bool) (int, error) {
	if router != nil && router.GetTargetAppID() != "" {
		return 0, errors.New("postgres backend does not support cross-app purge dispatch")
	}
	if err := be.purgeWorkflowStateLocal(ctx, id, force); err != nil {
		return 0, err
	}
	return 1, nil
}

func (be *postgresBackend) purgeWorkflowStateLocal(ctx context.Context, id api.InstanceID, force bool) error {
	if err := be.ensureDB(); err != nil {
		return err
	}

	tx, err := be.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if err := be.cleanupWorkflowStateInternal(ctx, tx, id, true); err != nil {
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	return nil
}

// Start implements backend.Backend
func (*postgresBackend) Start(context.Context) error {
	return nil
}

// Stop implements backend.Backend
func (be *postgresBackend) Stop(context.Context) error {
	if be.db != nil {
		be.db.Close()
		be.db = nil
	}
	return nil
}

func (be *postgresBackend) ensureDB() error {
	if be.db == nil {
		return backend.ErrNotInitialized
	}
	return nil
}

func (be *postgresBackend) String() string {
	connConfig := be.options.PgOptions.ConnConfig
	return (&url.URL{
		Scheme: "postgresql",
		User:   url.User(connConfig.User),
		Host:   net.JoinHostPort(connConfig.Host, fmt.Sprint(connConfig.Port)),
		Path:   connConfig.Database,
	}).String()
}
