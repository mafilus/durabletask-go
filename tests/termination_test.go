package tests

import (
	"errors"
	"testing"
	"time"

	"github.com/mafilus/durabletask-go/api/protos"
	"github.com/mafilus/durabletask-go/backend"
	"github.com/mafilus/durabletask-go/backend/runtimestate"
	"github.com/mafilus/durabletask-go/task"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// A persisted timer in an earlier work item, followed by a fresh timer/terminate
// batch. Keeping the boundary explicit distinguishes old work from proposals
// which have not yet left the executor.
func terminationTimerHistory() (old []*protos.HistoryEvent, tick, fired, terminated *protos.HistoryEvent) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	old = []*protos.HistoryEvent{
		{EventId: -1, Timestamp: timestamppb.New(now), EventType: &protos.HistoryEvent_WorkflowStarted{WorkflowStarted: &protos.WorkflowStartedEvent{}}},
		{EventId: -1, Timestamp: timestamppb.New(now), EventType: &protos.HistoryEvent_ExecutionStarted{ExecutionStarted: &protos.ExecutionStartedEvent{Name: "termination-test", WorkflowInstance: &protos.WorkflowInstance{InstanceId: "termination-test", ExecutionId: wrapperspb.String("generation-1")}}}},
		{EventId: 0, Timestamp: timestamppb.New(now), EventType: &protos.HistoryEvent_TimerCreated{TimerCreated: &protos.TimerCreatedEvent{FireAt: timestamppb.New(now.Add(5 * time.Second))}}},
	}
	tick = &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.New(now.Add(5 * time.Second)), EventType: &protos.HistoryEvent_WorkflowStarted{WorkflowStarted: &protos.WorkflowStartedEvent{}}}
	fired = &protos.HistoryEvent{EventId: -1, Timestamp: tick.Timestamp, EventType: &protos.HistoryEvent_TimerFired{TimerFired: &protos.TimerFiredEvent{TimerId: 0, FireAt: tick.Timestamp}}}
	terminated = &protos.HistoryEvent{EventId: -1, Timestamp: tick.Timestamp, EventType: &protos.HistoryEvent_ExecutionTerminated{ExecutionTerminated: &protos.ExecutionTerminatedEvent{Input: wrapperspb.String(`"stop"`)}}}
	return
}

func executeTerminationWorkflow(t *testing.T, workflow task.Workflow, old, fresh []*protos.HistoryEvent) *protos.WorkflowResponse {
	t.Helper()
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddWorkflowN("termination-test", workflow))
	response, err := task.NewTaskExecutor(registry).ExecuteWorkflow(t.Context(), "termination-test", old, fresh, backend.ExecuteOptions{})
	require.NoError(t, err)
	wire, err := protojson.Marshal(response)
	require.NoError(t, err)
	t.Logf("full SDK response: %s", wire)
	return response
}

func terminationCompletion(t *testing.T, response *protos.WorkflowResponse) *protos.CompleteWorkflowAction {
	t.Helper()
	var completion *protos.CompleteWorkflowAction
	for _, a := range response.Actions {
		if c := a.GetCompleteWorkflow(); c != nil {
			require.Nil(t, completion, "only one completion may win")
			completion = c
		}
	}
	require.NotNil(t, completion)
	return completion
}

func TestTerminationDropsUncommittedActivity(t *testing.T) {
	for _, first := range []bool{false, true} {
		name := "timer-first"
		if first {
			name = "terminate-first"
		}
		t.Run(name, func(t *testing.T) {
			old, tick, fired, terminated := terminationTimerHistory()
			fresh := []*protos.HistoryEvent{tick, fired, terminated}
			if first {
				fresh = []*protos.HistoryEvent{tick, terminated, fired}
			}
			response := executeTerminationWorkflow(t, func(ctx *task.WorkflowContext) (any, error) {
				if err := ctx.CreateTimer(5 * time.Second).Await(nil); err != nil {
					return nil, err
				}
				return nil, ctx.CallActivity("never-dispatch").Await(nil)
			}, old, fresh)
			completion := terminationCompletion(t, response)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, completion.WorkflowStatus)
			require.Equal(t, `"stop"`, completion.GetResult().GetValue())
			for _, a := range response.Actions {
				assert.Nil(t, a.GetScheduleTask(), "terminated turn must not propose a new activity")
			}
			assert.Len(t, response.Actions, 1, "only the terminal action is required for this unresolved turn")
		})
	}
}

func TestTerminationDropsContinueAsNewCarryovers(t *testing.T) {
	for _, first := range []bool{false, true} {
		name := "timer-first"
		if first {
			name = "terminate-first"
		}
		t.Run(name, func(t *testing.T) {
			old, tick, fired, terminated := terminationTimerHistory()
			buffered := &protos.HistoryEvent{EventId: -1, Timestamp: tick.Timestamp, EventType: &protos.HistoryEvent_EventRaised{EventRaised: &protos.EventRaisedEvent{Name: "unconsumed", Input: wrapperspb.String(`"buffered"`)}}}
			fresh := []*protos.HistoryEvent{tick, buffered, fired, terminated}
			if first {
				fresh = []*protos.HistoryEvent{tick, buffered, terminated, fired}
			}
			response := executeTerminationWorkflow(t, func(ctx *task.WorkflowContext) (any, error) {
				if err := ctx.CreateTimer(5 * time.Second).Await(nil); err != nil {
					return nil, err
				}
				ctx.ContinueAsNew("next-generation", task.WithKeepUnprocessedEvents())
				return nil, nil
			}, old, fresh)
			completion := terminationCompletion(t, response)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, completion.WorkflowStatus)
			require.Equal(t, `"stop"`, completion.GetResult().GetValue())
			assert.Empty(t, completion.CarryoverEvents, "a terminated generation must not carry events into another run")
			assert.Len(t, response.Actions, 1)
		})
	}
}

func TestTerminationPreservesWinningCompletion(t *testing.T) {
	for _, failed := range []bool{false, true} {
		name := "completed"
		if failed {
			name = "failed"
		}
		t.Run(name, func(t *testing.T) {
			old, tick, fired, terminated := terminationTimerHistory()
			response := executeTerminationWorkflow(t, func(ctx *task.WorkflowContext) (any, error) {
				if err := ctx.CreateTimer(5 * time.Second).Await(nil); err != nil {
					return nil, err
				}
				ctx.CallActivity("completion-side-work") // This completion wins before terminate.
				if failed {
					return nil, errors.New("winning failure")
				}
				return "winning result", nil
			}, old, []*protos.HistoryEvent{tick, fired, terminated})
			completion := terminationCompletion(t, response)
			if failed {
				require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED, completion.WorkflowStatus)
				require.Equal(t, "winning failure", completion.GetFailureDetails().GetErrorMessage())
			} else {
				require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, completion.WorkflowStatus)
				require.Equal(t, `"winning result"`, completion.GetResult().GetValue())
			}
			require.Len(t, response.Actions, 2, "a losing terminate must not filter the winning completion's other actions")
			require.Equal(t, "completion-side-work", response.Actions[0].GetScheduleTask().GetName())
		})
	}
}

func TestTerminationPreservesPersistedActivity(t *testing.T) {
	old, tick, fired, terminated := terminationTimerHistory()
	old = append(old, fired, &protos.HistoryEvent{EventId: 1, Timestamp: tick.Timestamp, EventType: &protos.HistoryEvent_TaskScheduled{TaskScheduled: &protos.TaskScheduledEvent{Name: "already-committed", TaskExecutionId: "committed-execution"}}})
	before := make([]*protos.HistoryEvent, len(old))
	for i, e := range old {
		before[i] = proto.Clone(e).(*protos.HistoryEvent)
	}
	response := executeTerminationWorkflow(t, func(ctx *task.WorkflowContext) (any, error) {
		if err := ctx.CreateTimer(5 * time.Second).Await(nil); err != nil {
			return nil, err
		}
		return nil, ctx.CallActivity("already-committed").Await(nil)
	}, old, []*protos.HistoryEvent{tick, terminated})
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, terminationCompletion(t, response).WorkflowStatus)
	require.Len(t, response.Actions, 1, "persisted activity must not be emitted again")
	for i, e := range old {
		require.True(t, proto.Equal(before[i], e), "existing history must stay unchanged")
	}
}

func TestTerminationPreservesResolvedSchedule(t *testing.T) {
	for _, kind := range []string{"activity", "timer", "child"} {
		t.Run(kind, func(t *testing.T) {
			old, tick, fired, terminated := terminationTimerHistory()
			resolution := &protos.HistoryEvent{EventId: -1, Timestamp: tick.Timestamp}
			switch kind {
			case "activity":
				resolution.EventType = &protos.HistoryEvent_TaskCompleted{TaskCompleted: &protos.TaskCompletedEvent{TaskScheduledId: 1, TaskExecutionId: "resolved-execution", Result: wrapperspb.String(`"done"`)}}
			case "timer":
				resolution.EventType = &protos.HistoryEvent_TimerFired{TimerFired: &protos.TimerFiredEvent{TimerId: 1, FireAt: tick.Timestamp}}
			case "child":
				resolution.EventType = &protos.HistoryEvent_ChildWorkflowInstanceCompleted{ChildWorkflowInstanceCompleted: &protos.ChildWorkflowInstanceCompletedEvent{TaskScheduledId: 1, Result: wrapperspb.String(`"done"`)}}
			}
			fresh := []*protos.HistoryEvent{tick, resolution, fired, terminated}
			response := executeTerminationWorkflow(t, func(ctx *task.WorkflowContext) (any, error) {
				if err := ctx.CreateTimer(5 * time.Second).Await(nil); err != nil {
					return nil, err
				}
				var first task.Task
				switch kind {
				case "activity":
					first = ctx.CallActivity("resolved")
				case "timer":
					first = ctx.CreateTimer(time.Hour)
				case "child":
					first = ctx.CallChildWorkflow("resolved-child")
				}
				if err := first.Await(nil); err != nil {
					return nil, err
				}
				return nil, ctx.WaitForSingleEvent("hold", -1).Await(nil)
			}, old, fresh)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, terminationCompletion(t, response).WorkflowStatus)
			require.Len(t, response.Actions, 2, "keep just the factual schedule and terminal, not the hold timer")
			factual := response.Actions[0]
			require.Equal(t, int32(1), factual.Id)
			switch kind {
			case "activity":
				require.Equal(t, "resolved-execution", factual.GetScheduleTask().GetTaskExecutionId())
			case "timer":
				require.NotNil(t, factual.GetCreateTimer())
			case "child":
				require.NotNil(t, factual.GetCreateChildWorkflow())
			}
			state := runtimestate.NewWorkflowRuntimeState("termination-test", nil, old)
			for _, e := range fresh {
				require.NoError(t, runtimestate.AddEvent(state, e))
			}
			_, err := runtimestate.NewApplier("local-app", "").Actions(state, response.CustomStatus, response.Actions, nil, nil)
			require.NoError(t, err)
			require.Empty(t, state.PendingTasks)
			require.Empty(t, state.PendingTimers)
			require.Empty(t, state.PendingMessages)
			var found bool
			for _, e := range state.NewEvents {
				if e.EventId == 1 && (e.GetTaskScheduled() != nil || e.GetTimerCreated() != nil || e.GetChildWorkflowInstanceCreated() != nil) {
					found = true
				}
			}
			require.True(t, found, "the resolved schedule must survive in history")
		})
	}
}

func TestTerminationDropsOtherUncommittedWork(t *testing.T) {
	for _, kind := range []string{"timer", "child", "detached", "orphan-wrong-id", "orphan-wrong-kind"} {
		t.Run(kind, func(t *testing.T) {
			old, tick, fired, terminated := terminationTimerHistory()
			fresh := []*protos.HistoryEvent{tick}
			if kind == "orphan-wrong-id" || kind == "orphan-wrong-kind" {
				id := int32(1)
				if kind == "orphan-wrong-id" {
					id = 7
				}
				fresh = append(fresh, &protos.HistoryEvent{EventId: -1, Timestamp: tick.Timestamp, EventType: &protos.HistoryEvent_TaskCompleted{TaskCompleted: &protos.TaskCompletedEvent{TaskScheduledId: id, Result: wrapperspb.String(`null`)}}})
			}
			fresh = append(fresh, fired, terminated)
			response := executeTerminationWorkflow(t, func(ctx *task.WorkflowContext) (any, error) {
				if err := ctx.CreateTimer(5 * time.Second).Await(nil); err != nil {
					return nil, err
				}
				switch kind {
				case "timer":
					return nil, ctx.CreateTimer(time.Hour).Await(nil)
				case "child", "orphan-wrong-kind":
					return nil, ctx.CallChildWorkflow("child").Await(nil)
				case "detached":
					if _, err := ctx.ScheduleNewWorkflow("detached"); err != nil {
						return nil, err
					}
					return nil, ctx.WaitForSingleEvent("hold", -1).Await(nil)
				default:
					return nil, ctx.CallActivity("unresolved").Await(nil)
				}
			}, old, fresh)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, terminationCompletion(t, response).WorkflowStatus)
			require.Len(t, response.Actions, 1, "no unresolved proposal may escape termination")
		})
	}
}
