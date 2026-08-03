package repositorystate

type FaultPoint string

const (
	FaultBeforeInitialization FaultPoint = "before-initialization"
	FaultAfterInitialization  FaultPoint = "after-initialization"
	FaultAfterIdentityPublish FaultPoint = "after-identity-publish"
	FaultBeforeCommitPublish  FaultPoint = "before-commit-publish"
	FaultAfterCommitPublish   FaultPoint = "after-commit-publish"
	FaultBeforeHEADRename     FaultPoint = "before-head-rename"
	FaultAfterHEADRename      FaultPoint = "after-head-rename"
	FaultDuringReadback       FaultPoint = "during-readback"
	FaultDuringLockCleanup    FaultPoint = "during-lock-cleanup"
	FaultBeforeIntentPublish  FaultPoint = "before-retention-intent-publish"
	FaultAfterIntentPublish   FaultPoint = "after-retention-intent-publish"
	FaultDuringIntentReadback FaultPoint = "during-retention-intent-readback"
	FaultBeforeForget         FaultPoint = "before-retention-forget"
	FaultAfterForget          FaultPoint = "after-retention-forget"
	FaultBeforePrune          FaultPoint = "before-retention-prune"
	FaultAfterPrune           FaultPoint = "after-retention-prune"
	FaultBeforeResultPublish  FaultPoint = "before-retention-result-publish"
	FaultAfterResultPublish   FaultPoint = "after-retention-result-publish"
	FaultDuringResultReadback FaultPoint = "during-retention-result-readback"
)

type FaultInjector func(FaultPoint) error

func inject(injector FaultInjector, point FaultPoint) error {
	if injector == nil {
		return nil
	}
	return injector(point)
}
