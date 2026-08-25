package pgq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// Handler processes a single job. Returning an error marks the job for
// retry. Returning an error wrapped in ErrCancel sends the job straight to
// the dead letter state instead.
type Handler func(ctx context.Context, job *JobContext) error

// ErrCancel wraps a handler error to signal that the job is invalid and
// retrying it would be pointless, so it should go straight to dead.
var ErrCancel = errors.New("pgq: cancel job")

// JobContext carries a job's metadata into its handler.
type JobContext struct {
	// ID is the job's row id.
	ID int64
	// Kind is the job kind that was registered with this handler.
	Kind string
	// Attempt is the number of this attempt, starting at 1.
	Attempt int
	// MaxAttempts is how many attempts the job gets before it goes dead.
	MaxAttempts int

	payload []byte
}

// Unmarshal decodes the job's payload into v.
func (j *JobContext) Unmarshal(v any) error {
	if err := json.Unmarshal(j.payload, v); err != nil {
		return fmt.Errorf("unmarshal payload: %w", err)
	}
	return nil
}
