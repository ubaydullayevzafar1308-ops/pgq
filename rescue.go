package pgq

import (
	"context"
	"fmt"
	"time"
)

const rescueSQL = `
UPDATE pgq_jobs
SET status = 'pending', run_at = now(), locked_at = NULL, locked_by = NULL, updated_at = now()
WHERE status = 'running' AND locked_at < $1`

// rescueStuck returns jobs that have been running longer than RescueAfter
// back to pending. A worker can die (SIGKILL, OOM) while holding a lock, and
// without this those jobs would stay locked and never run again.
func (w *Worker) rescueStuck(ctx context.Context) error {
	cutoff := time.Now().Add(-w.cfg.RescueAfter)
	if _, err := w.pool.Exec(ctx, rescueSQL, cutoff); err != nil {
		return fmt.Errorf("rescue stuck jobs: %w", err)
	}
	return nil
}
