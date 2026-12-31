package task

type Status string

const (
	Pending   Status = "PENDING"
	Running   Status = "RUNNING"
	Completed Status = "COMPLETED"
	Failed    Status = "FAILED"
	Cancelled Status = "CANCELLED"
)

func (s Status) Terminal() bool { return s == Completed || s == Failed || s == Cancelled }
