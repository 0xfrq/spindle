package execution

import "errors"

// Domain errors returned by the execution engine. Transport layers map them to
// HTTP status codes or gRPC status codes.
var (
	ErrRunNotFound         = errors.New("workflow run not found")
	ErrTaskNotFound        = errors.New("task run not found")
	ErrAttemptNotFound     = errors.New("task attempt not found")
	ErrRunNotCancellable   = errors.New("workflow run cannot be cancelled in its current state")
	ErrRunNotRetryable     = errors.New("workflow run is not in a retryable terminal state")
	ErrVersionNotFound     = errors.New("workflow version not found")
	ErrStaleLease          = errors.New("lease token is not current for this attempt")
	ErrAttemptNotActive    = errors.New("attempt is no longer active")
	ErrAttemptNotLeased    = errors.New("attempt is not awaiting acceptance")
	ErrWorkerNotRegistered = errors.New("worker is not registered or not online")
	ErrWorkerNotFound      = errors.New("worker not found")
	ErrRunNotRunning       = errors.New("workflow run is not running")
	ErrInvalidResult       = errors.New("invalid task result")
	ErrWorkflowNotFound    = errors.New("workflow not found")
	ErrScheduleNotFound    = errors.New("schedule not found")
	ErrInvalidSchedule     = errors.New("invalid schedule")
	ErrRunWorkflowFailed   = errors.New("workflow version could not be loaded")
)
