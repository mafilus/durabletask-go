package postgres

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mafilus/durabletask-go/backend"
	"github.com/pashagolub/pgxmock/v4"
	"github.com/stretchr/testify/require"
)

func TestIdlePollingBackoff(t *testing.T) {
	for _, workflow := range []bool{false, true} {
		name := "activity"
		if workflow {
			name = "workflow"
		}
		for _, cancelWhileIdle := range []bool{false, true} {
			mode := "retry"
			if cancelWhileIdle {
				mode = "cancel"
			}
			t.Run(name+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					mockDB, err := pgxmock.NewPool()
					require.NoError(t, err)
					t.Cleanup(mockDB.Close)
					be := &postgresBackend{db: mockDB, options: &PostgresOptions{}, logger: backend.DefaultLogger()}
					expectPoll := func(pollErr error) {
						if workflow {
							mockDB.ExpectBegin()
							mockDB.ExpectQuery("UPDATE Instances SET").WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnError(pollErr)
							mockDB.ExpectRollback()
						} else {
							mockDB.ExpectQuery("UPDATE NewTasks SET").WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnError(pollErr)
						}
					}
					expectPoll(pgx.ErrNoRows)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					wantErr := errors.New("next poll reached")
					if cancelWhileIdle {
						wantErr = context.Canceled
						timer := time.AfterFunc(20*time.Millisecond, cancel)
						defer timer.Stop()
					} else {
						expectPoll(wantErr)
					}
					started := time.Now()
					if workflow {
						_, err = be.NextWorkflowWorkItem(ctx)
					} else {
						_, err = be.NextActivityWorkItem(ctx)
					}
					require.ErrorIs(t, err, wantErr)
					elapsed := time.Since(started)
					if cancelWhileIdle {
						require.Equal(t, 20*time.Millisecond, elapsed, "cancellation must interrupt the idle wait")
					} else {
						require.GreaterOrEqual(t, elapsed, 47500*time.Microsecond, "an empty queue must not be polled again immediately")
						require.LessOrEqual(t, elapsed, 52500*time.Microsecond)
					}
					require.NoError(t, mockDB.ExpectationsWereMet())
				})
			})
		}
	}
}
