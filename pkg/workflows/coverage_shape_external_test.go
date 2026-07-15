package workflows_test

import "testing"

func TestIntegrationWorkflowControllerAndDefinitionWorkflows(t *testing.T) {
	t.Run("primary chain", TestControllerExecutesCommandAgentConditionNotificationAction)
	t.Run("parallel join", TestControllerFansOutAndWaitsForParallelJoin)
	t.Run("persisted result recovery", TestControllerRecoveryPropagatesPersistedNodeResult)
	t.Run("retry and continue", TestControllerRetriesAndContinuesExplicitFailure)
	t.Run("published revision required", TestControllerRejectsUnpublishedWorkflow)
	t.Run("active stop", TestControllerStopCancelsActiveAttemptAndConverges)
	t.Run("expired attempt recovery", TestControllerRecoversExpiredAttemptsSafely)
	t.Run("large output downstream", TestControllerLoadsLargeArtifactForDownstreamCEL)
	t.Run("large inputs", TestControllerPersistsLargeRunNodeAndAttemptInputs)
	t.Run("large action and run outputs", TestControllerPersistsLargeActionAndRunOutputs)
	t.Run("large HTTP response", TestControllerPersistsLargeHTTPResponse)
	t.Run("draft publish revision", TestDefinitionServiceDraftValidatePublishAndImmutableRevision)
	t.Run("agent and action references", TestDefinitionServiceValidatesAgentAndActionReferences)
	t.Run("scheduled trigger enable", TestDefinitionServiceEnablingScheduledTriggerComputesNextFire)
	t.Run("event trigger high water", TestDefinitionServiceEventTriggersDoNotReplayBeforePublicationOrEnablement)
}

func TestE2EWorkflowControllerAndDefinitionWorkflows(t *testing.T) {
	TestIntegrationWorkflowControllerAndDefinitionWorkflows(t)
}
