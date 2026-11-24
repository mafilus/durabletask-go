package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mafilus/durabletask-go/api"
	"github.com/mafilus/durabletask-go/api/protos"
	"github.com/mafilus/durabletask-go/backend"
	"github.com/mafilus/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Restrict polling to one genuinely acquired PG work item, so assertions can
// inspect durable parent/cascade messages before another worker consumes them.
// Loading, processing, applying, completing and SQL writes remain native.
type terminationOneItemBackend struct {
	backend.Backend
	item *backend.WorkflowWorkItem
	once sync.Once
	done chan terminationCommit
}
type terminationCommit struct {
	item *backend.WorkflowWorkItem
	err  error
}

func (b *terminationOneItemBackend) NextWorkflowWorkItem(ctx context.Context) (*backend.WorkflowWorkItem, error) {
	var item *backend.WorkflowWorkItem
	b.once.Do(func() { item = b.item })
	if item != nil {
		return item, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
func (b *terminationOneItemBackend) CompleteWorkflowWorkItem(ctx context.Context, item *backend.WorkflowWorkItem) error {
	err := b.Backend.CompleteWorkflowWorkItem(ctx, item)
	b.done <- terminationCommit{item: item, err: err}
	return err
}

type terminationRecordingExecutor struct {
	backend.Executor
	response *protos.WorkflowResponse
}

func (e *terminationRecordingExecutor) ExecuteWorkflow(ctx context.Context, id api.InstanceID, old, fresh []*protos.HistoryEvent, opts backend.ExecuteOptions) (*protos.WorkflowResponse, error) {
	r, err := e.Executor.ExecuteWorkflow(ctx, id, old, fresh, opts)
	if r != nil {
		e.response = proto.Clone(r).(*protos.WorkflowResponse)
	}
	return r, err
}
func processTerminationItem(t *testing.T, be *postgresBackend, registry *task.TaskRegistry, id string) *backend.WorkflowWorkItem {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	item, err := be.GetWorkflowWorkItem(ctx)
	require.NoError(t, err)
	require.Equal(t, id, string(item.InstanceID))
	single := &terminationOneItemBackend{Backend: be, item: item, done: make(chan terminationCommit, 1)}
	executor := &terminationRecordingExecutor{Executor: task.NewTaskExecutor(registry)}
	worker := backend.NewWorkflowWorker(backend.WorkflowWorkerOptions{Backend: single, Executor: executor, Logger: backend.DefaultLogger()}, backend.WithMaxParallelism(1))
	worker.Start(ctx)
	defer func() {
		drain, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		require.NoError(t, worker.StopAndDrain(drain))
	}()
	select {
	case committed := <-single.done:
		require.NoError(t, committed.err)
		wire, err := protojson.Marshal(executor.response)
		require.NoError(t, err)
		t.Logf("persisted SDK response: %s", wire)
		return committed.item
	case <-ctx.Done():
		t.Fatal("native processor did not persist the work item before the deadline")
		return nil
	}
}
func terminationIngress(event any) *protos.HistoryEvent {
	e := &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now()}
	switch v := event.(type) {
	case *protos.TimerFiredEvent:
		e.EventType = &protos.HistoryEvent_TimerFired{TimerFired: v}
	case *protos.ExecutionTerminatedEvent:
		e.EventType = &protos.HistoryEvent_ExecutionTerminated{ExecutionTerminated: v}
	case *protos.EventRaisedEvent:
		e.EventType = &protos.HistoryEvent_EventRaised{EventRaised: v}
	case *protos.TaskCompletedEvent:
		e.EventType = &protos.HistoryEvent_TaskCompleted{TaskCompleted: v}
	default:
		panic("unsupported test event")
	}
	return e
}
func terminationHistory(t *testing.T, be *postgresBackend, id string) []*protos.HistoryEvent {
	t.Helper()
	state, err := be.GetWorkflowRuntimeState(t.Context(), &backend.WorkflowWorkItem{InstanceID: api.InstanceID(id)})
	require.NoError(t, err)
	return state.OldEvents
}
func terminationQueuedEvents(t *testing.T, be *postgresBackend, id string) []*protos.HistoryEvent {
	t.Helper()
	rows, err := be.db.Query(t.Context(), "SELECT EventPayload FROM NewEvents WHERE InstanceID=$1 ORDER BY SequenceNumber", id)
	require.NoError(t, err)
	defer rows.Close()
	var events []*protos.HistoryEvent
	for rows.Next() {
		var payload []byte
		require.NoError(t, rows.Scan(&payload))
		e, err := backend.UnmarshalHistoryEvent(payload)
		require.NoError(t, err)
		events = append(events, e)
	}
	require.NoError(t, rows.Err())
	return events
}

func TestTerminationPostgresNoNewWork(t *testing.T) {
	for _, kind := range []string{"activity", "timer", "child", "detached", "can", "early-resolved", "completed", "failed"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			be := newDurabilityBackend(t, 30*time.Second, 30*time.Second)
			resetDurabilityTables(t, ctx, be)
			registry := task.NewTaskRegistry()
			require.NoError(t, registry.AddWorkflowN("source", func(ctx *task.WorkflowContext) (any, error) {
				if err := ctx.CreateTimer(time.Hour).Await(nil); err != nil {
					return nil, err
				}
				switch kind {
				case "timer":
					return nil, ctx.CreateTimer(2 * time.Hour).Await(nil)
				case "child":
					return nil, ctx.CallChildWorkflow("uncommitted-child").Await(nil)
				case "detached":
					if _, err := ctx.ScheduleNewWorkflow("uncommitted-detached"); err != nil {
						return nil, err
					}
					return nil, ctx.WaitForSingleEvent("hold", -1).Await(nil)
				case "can":
					ctx.ContinueAsNew("next", task.WithKeepUnprocessedEvents())
					return nil, nil
				case "completed":
					return "winning", nil
				case "failed":
					return nil, errors.New("winning failure")
				case "early-resolved":
					var value string
					if err := ctx.CallActivity("already-resolved").Await(&value); err != nil {
						return nil, err
					}
					if value != "acquired" {
						return nil, errors.New("lost acquired result")
					}
					return nil, ctx.WaitForSingleEvent("hold", -1).Await(nil)
				default:
					return nil, ctx.CallActivity("uncommitted-activity").Await(nil)
				}
			}))
			require.NoError(t, be.CreateWorkflowInstance(ctx, &backend.CreateWorkflowInstanceRequest{StartEvent: independentOriginStart("source", "generation-1", nil)}))
			processTerminationItem(t, be, registry, "source")
			before := terminationHistory(t, be, "source")
			queuedBefore := terminationQueuedEvents(t, be, "source")
			require.Len(t, queuedBefore, 1, "original future timer must be persisted")
			require.NotNil(t, queuedBefore[0].GetTimerFired())
			if kind == "can" {
				require.NoError(t, be.AddNewWorkflowEvent(ctx, "source", terminationIngress(&protos.EventRaisedEvent{Name: "unconsumed", Input: wrapperspb.String(`"keep-history"`)})))
			}
			if kind == "early-resolved" {
				require.NoError(t, be.AddNewWorkflowEvent(ctx, "source", terminationIngress(&protos.TaskCompletedEvent{TaskScheduledId: 1, TaskExecutionId: "acquired-execution", Result: wrapperspb.String(`"acquired"`)})))
			}
			require.NoError(t, be.AddNewWorkflowEvent(ctx, "source", terminationIngress(&protos.TimerFiredEvent{TimerId: 0, FireAt: timestamppb.Now()})))
			require.NoError(t, be.AddNewWorkflowEvent(ctx, "source", terminationIngress(&protos.ExecutionTerminatedEvent{Input: wrapperspb.String(`"stop"`)})))
			processed := processTerminationItem(t, be, registry, "source")
			require.Empty(t, processed.State.PendingTasks)
			require.Empty(t, processed.State.PendingTimers)
			require.Empty(t, processed.State.PendingMessages)
			require.Zero(t, countRows(t, ctx, be, "NewTasks"))
			activity, err := be.getActivityWorkItem(ctx)
			require.ErrorIs(t, err, errNoWorkItems)
			require.Nil(t, activity)
			require.Equal(t, 1, countRows(t, ctx, be, "Instances"), "no child/detached instance or new generation")
			var status, generation string
			require.NoError(t, be.db.QueryRow(ctx, "SELECT RuntimeStatus, ExecutionID FROM Instances WHERE InstanceID='source'").Scan(&status, &generation))
			expected := "TERMINATED"
			if kind == "completed" {
				expected = "COMPLETED"
			}
			if kind == "failed" {
				expected = "FAILED"
			}
			require.Equal(t, expected, status)
			require.Equal(t, "generation-1", generation)
			after := terminationHistory(t, be, "source")
			require.Greater(t, len(after), len(before))
			for i, e := range before {
				require.True(t, proto.Equal(e, after[i]), "pre-existing history must not be rewritten")
			}
			var schedules int
			for _, e := range after {
				if scheduled := e.GetTaskScheduled(); scheduled != nil {
					schedules++
					require.Equal(t, "early-resolved", kind)
					require.Equal(t, "acquired-execution", scheduled.TaskExecutionId)
				}
				if e.GetExecutionCompleted() != nil {
					require.Equal(t, processed.State.CompletedEvent.WorkflowStatus, e.GetExecutionCompleted().WorkflowStatus)
				}
			}
			if kind == "early-resolved" {
				require.Equal(t, 1, schedules)
			} else {
				require.Zero(t, schedules)
			}
			queuedAfter := terminationQueuedEvents(t, be, "source")
			require.Len(t, queuedAfter, 1, "do not remove or add to the pre-existing future timer")
			require.True(t, proto.Equal(queuedBefore[0], queuedAfter[0]))
		})
	}
}

func TestTerminationPostgresPreservesParentAndCascade(t *testing.T) {
	for _, recurse := range []bool{false, true} {
		name := "non-recursive"
		if recurse {
			name = "recursive"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			be := newDurabilityBackend(t, 30*time.Second, 30*time.Second)
			resetDurabilityTables(t, ctx, be)
			registry := task.NewTaskRegistry()
			require.NoError(t, registry.AddWorkflowN("root", func(ctx *task.WorkflowContext) (any, error) {
				return nil, ctx.CallChildWorkflow("source", task.WithChildWorkflowInstanceID("source")).Await(nil)
			}))
			require.NoError(t, registry.AddWorkflowN("source", func(ctx *task.WorkflowContext) (any, error) {
				ctx.CallChildWorkflow("leaf", task.WithChildWorkflowInstanceID("leaf"))
				if err := ctx.CreateTimer(time.Hour).Await(nil); err != nil {
					return nil, err
				}
				return nil, ctx.CallActivity("uncommitted").Await(nil)
			}))
			require.NoError(t, registry.AddWorkflowN("leaf", func(ctx *task.WorkflowContext) (any, error) { return nil, ctx.CreateTimer(2 * time.Hour).Await(nil) }))
			require.NoError(t, be.CreateWorkflowInstance(ctx, &backend.CreateWorkflowInstanceRequest{StartEvent: independentOriginStart("root", "root-generation", nil)}))
			processTerminationItem(t, be, registry, "root")
			processTerminationItem(t, be, registry, "source")
			processTerminationItem(t, be, registry, "leaf")
			sourceBefore := terminationHistory(t, be, "source")
			require.NoError(t, be.AddNewWorkflowEvent(ctx, "source", terminationIngress(&protos.TimerFiredEvent{TimerId: 1, FireAt: timestamppb.Now()})))
			require.NoError(t, be.AddNewWorkflowEvent(ctx, "source", terminationIngress(&protos.ExecutionTerminatedEvent{Recurse: recurse, Input: wrapperspb.String(`"stop"`)})))
			item := processTerminationItem(t, be, registry, "source")
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, item.State.CompletedEvent.WorkflowStatus)
			require.Empty(t, item.State.PendingTasks)
			require.Zero(t, countRows(t, ctx, be, "NewTasks"))
			rootQueue := terminationQueuedEvents(t, be, "root")
			require.Len(t, rootQueue, 1)
			failure := rootQueue[0].GetChildWorkflowInstanceFailed()
			require.NotNil(t, failure)
			require.Contains(t, failure.GetFailureDetails().GetErrorMessage(), "TERMINATED")
			leafQueue := terminationQueuedEvents(t, be, "leaf")
			cascades := 0
			for _, e := range leafQueue {
				if et := e.GetExecutionTerminated(); et != nil {
					cascades++
					require.True(t, et.Recurse)
					require.Equal(t, `"stop"`, et.GetInput().GetValue())
				}
			}
			expected := 0
			if recurse {
				expected = 1
			}
			require.Equal(t, expected, cascades)
			sourceAfter := terminationHistory(t, be, "source")
			for i, e := range sourceBefore {
				require.True(t, proto.Equal(e, sourceAfter[i]))
			}
			// The native parent result precedes the cascade in FIFO order.
			// Consume it through the real parent workflow before the leaf.
			processTerminationItem(t, be, registry, "root")
			if recurse {
				processTerminationItem(t, be, registry, "leaf")
				var leafStatus string
				require.NoError(t, be.db.QueryRow(ctx, "SELECT RuntimeStatus FROM Instances WHERE InstanceID='leaf'").Scan(&leafStatus))
				require.Equal(t, "TERMINATED", leafStatus)
			}
		})
	}
}
