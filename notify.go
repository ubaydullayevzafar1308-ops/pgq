package pgq

import (
	"context"
	"time"
)

// notifyLoop listens for pgq_jobs notifications and pings wake whenever one
// arrives for this worker's queue. It reconnects and keeps listening for as
// long as ctx is alive: a dropped connection here only costs the speed
// boost, since the regular poll ticker keeps working underneath it either way.
func (w *Worker) notifyLoop(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		w.listen(ctx, wake)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (w *Worker) listen(ctx context.Context, wake chan<- struct{}) {
	conn, err := w.pool.Acquire(ctx)
	if err != nil {
		return
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, "LISTEN pgq_jobs"); err != nil {
		w.cfg.Logger.Error("listen pgq_jobs", "error", err)
		return
	}

	for {
		n, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return
		}
		if n.Payload != w.cfg.Queue {
			continue
		}
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}
