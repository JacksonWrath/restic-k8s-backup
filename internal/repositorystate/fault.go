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
)

type FaultInjector func(FaultPoint) error

func inject(injector FaultInjector, point FaultPoint) error {
	if injector == nil {
		return nil
	}
	return injector(point)
}
