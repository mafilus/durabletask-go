package task

import (
	"testing"
	"time"

	"github.com/mafilus/durabletask-go/api/protos"
	"github.com/mafilus/durabletask-go/backend"
	"github.com/mafilus/durabletask-go/backend/runtimestate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The Go workflow API currently exposes neither SendEvent nor an unknown
// action constructor. Supply those proposals at the context boundary, then
// exercise the actual executor and applier, without adding a public API.
func TestTerminationRejectsUnresolvedProtocolProposals(t *testing.T) {
	for _, kind := range []string{"send-event", "terminate-other", "unknown"} {
		t.Run(kind, func(t *testing.T) {
			registry := NewTaskRegistry()
			require.NoError(t, registry.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
				id := ctx.getNextSequenceNumber()
				action := &protos.WorkflowAction{Id: id}
				switch kind {
				case "send-event":
					action.WorkflowActionType = &protos.WorkflowAction_SendEvent{SendEvent: &protos.SendEventAction{Instance: &protos.WorkflowInstance{InstanceId: "other"}, Name: "uncommitted"}}
				case "terminate-other":
					action.WorkflowActionType = &protos.WorkflowAction_TerminateWorkflow{TerminateWorkflow: &protos.TerminateWorkflowAction{InstanceId: "other"}}
				}
				ctx.pendingActions[id] = action
				return nil, ctx.CreateTimer(time.Hour).Await(nil)
			}))
			fresh := []*protos.HistoryEvent{evExecutionStarted("wf"), {EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_ExecutionTerminated{ExecutionTerminated: &protos.ExecutionTerminatedEvent{}}}}
			response, err := NewTaskExecutor(registry).ExecuteWorkflow(t.Context(), "protocol-test", nil, fresh, backend.ExecuteOptions{})
			require.NoError(t, err)
			require.Len(t, response.Actions, 1)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, response.Actions[0].GetCompleteWorkflow().GetWorkflowStatus())
			state := runtimestate.NewWorkflowRuntimeState("protocol-test", nil, fresh)
			_, err = runtimestate.NewApplier("local-app", "").Actions(state, response.CustomStatus, response.Actions, nil, nil)
			require.NoError(t, err)
			require.Empty(t, state.PendingTasks)
			require.Empty(t, state.PendingTimers)
			require.Empty(t, state.PendingMessages)
		})
	}
}
