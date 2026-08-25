package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ubaydullayevzafar1308-ops/pgq"
)

type receiptPayload struct {
	OrderID int `json:"order_id"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://pgq:pgq@localhost:5432/pgq"
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pgq.Migrate(ctx, pool); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}

	client := pgq.NewClient(pool)
	for i := 1; i <= 3; i++ {
		if _, err := client.Enqueue(ctx, pgq.Job{
			Kind:    "send_receipt",
			Payload: receiptPayload{OrderID: i},
		}); err != nil {
			fmt.Fprintln(os.Stderr, "enqueue:", err)
			os.Exit(1)
		}
	}

	worker := pgq.NewWorker(pool, pgq.Config{})
	worker.Register("send_receipt", func(ctx context.Context, j *pgq.JobContext) error {
		var p receiptPayload
		if err := j.Unmarshal(&p); err != nil {
			return err
		}
		slog.Info("sending receipt", "order_id", p.OrderID)
		return nil
	})

	slog.Info("worker running, press ctrl+c to stop")
	if err := worker.Run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "run:", err)
		os.Exit(1)
	}
}
