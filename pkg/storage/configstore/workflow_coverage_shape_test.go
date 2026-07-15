package configstore

import "testing"

func TestIntegrationConfigStoreWorkflowPersistence(t *testing.T) {
	t.Run("schema", TestWorkflowSchemaIncludesAllDurableDomains)
	t.Run("definition and revision", TestWorkflowDefinitionDraftAndImmutablePublish)
	t.Run("atomic create", TestWorkflowCreateWithDraftIsAtomic)
	t.Run("run claim and events", TestWorkflowRunClaimLeaseCompletionAndEventResume)
	t.Run("artifact references", TestWorkflowRunStorePersistsArtifactReferencesAndRejectsOversizedInlineValues)
	t.Run("auxiliary persistence", TestWorkflowAuxiliaryPersistenceAndCursorCAS)
	t.Run("CAS concurrency", TestWorkflowDraftAndCursorCASConcurrency)
	t.Run("cancellation race", TestWorkflowCancellationWinsAgainstNonCanceledTerminalTransition)
	t.Run("retry schedule", TestWorkflowRetryWaitBecomesClaimableAtReadyTime)
	t.Run("parallelism and sandbox groups", TestWorkflowClaimEnforcesRunParallelismAndSandboxGroups)
	t.Run("serial workflow runs", TestWorkflowClaimEnforcesSerialWorkflowRuns)
	t.Run("parallel workflow runs", TestWorkflowClaimAllowsParallelWorkflowRuns)
}

func TestE2EConfigStoreWorkflowPersistence(t *testing.T) {
	TestIntegrationConfigStoreWorkflowPersistence(t)
}
