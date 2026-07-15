package workflows

import "testing"

func TestIntegrationWorkflowEngineWorkflows(t *testing.T) {
	t.Run("scheduler", TestWorkflowSchedulerProcessesScheduledAndEventTriggers)
	t.Run("scheduler chain depth", TestWorkflowSchedulerSkipsExcessiveEventChainAndPreEnableEvents)
	t.Run("large output artifact", TestArtifactStorePersistsAndLoadsLargeOutput)
	t.Run("small output artifact", TestArtifactStoreKeepsSmallOutputInlineAndProtectsRoot)
	t.Run("large input artifact", TestArtifactStorePersistsAndLoadsLargeInputs)
	t.Run("provided artifacts", TestArtifactStoreCopiesProvidedArtifactsIntoRunDirectory)
	t.Run("condition and transform", TestBuiltinExecutorsEvaluateConditionAndTransform)
	t.Run("HTTP idempotency", TestHTTPExecutorSendsIdempotencyKeyAndDecodesJSON)
	t.Run("large HTTP result", TestHTTPExecutorReturnsResponseLargerThanSQLiteInlineLimit)
	t.Run("action provider", TestActionExecutorUsesRegisteredProvider)
	t.Run("structured agent result", TestAgentExecutorPrefersStructuredResult)
	t.Run("parallel graph validation", TestValidateWorkflowSpecAcceptsParallelJoin)
	t.Run("cycle validation", TestValidateWorkflowSpecRejectsCycle)
	t.Run("reachability validation", TestValidateWorkflowSpecRejectsUnreachableNode)
	t.Run("identifier validation", TestValidateWorkflowSpecRejectsDuplicateIdentifiers)
	t.Run("trigger root validation", TestValidateWorkflowSpecRequiresTriggerRoot)
	t.Run("CEL references", TestValidateWorkflowSpecChecksCELNodeReferences)
	t.Run("CEL mapping", TestExpressionEnvironmentMapsAndBooleanConditions)
	t.Run("side effect retry", TestValidateWorkflowSpecWarnsOnSideEffectRetry)
}

func TestE2EWorkflowEngineWorkflows(t *testing.T) {
	TestIntegrationWorkflowEngineWorkflows(t)
}
