package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	_ "github.com/lib/pq"
)

// This program mimics a beaver family collecting sticks for the winter.
// Refactor goals: remove data races, avoid busy-waiting, and model multi-day
// excursions explicitly so IDs remain consistent under concurrency.
// Each excursion is recorded with an excursion_id and a segment number.
// Multi-day excursions share the same excursion_id with segment = 1..N.
type Job struct {
	ExcursionID int64
	Segment     int
}

type JobQueue struct {
	// Channel-based queue replaces shared slice to avoid races and busy-spins.
	jobs       chan Job
	workers    int
	db         *sql.DB
	// Prepared statement reduces per-job parse/plan overhead.
	insertStmt *sql.Stmt
	// WaitGroup provides a deterministic, graceful shutdown.
	wg         sync.WaitGroup
	// stopOnce ensures Stop() is idempotent.
	stopOnce   sync.Once
}

const (
	// These constants are operational knobs for demo and testing.
	workerCount = 5
	queueBuffer = 16

	// Timeouts prevent a stuck DB call from stalling all workers.
	dbOpTimeout   = 2 * time.Second
	schemaTimeout = 5 * time.Second

	// Demo connection string; in production this should be configured.
	dbConnString = "postgres://postgres:secret5@localhost:5432/postgres?sslmode=disable"
)

func NewJobQueue(workers int, dbConn *sql.DB) *JobQueue {
	// Ensure a functional minimum; avoids surprising zero-worker configs.
	if workers < 1 {
		workers = 1
	}
	buffer := queueBuffer
	// Keep the buffer at least equal to worker count to reduce short-term
	// producer blocking while still applying backpressure when the system is busy.
	if buffer < workers {
		buffer = workers
	}

	return &JobQueue{
		jobs:    make(chan Job, buffer),
		workers: workers,
		db:      dbConn,
	}
}

// StartProcessing launches the worker pool and prepares the shared statement
// before any workers run to fail fast on DB errors.
func (jq *JobQueue) StartProcessing(ctx context.Context) error {
	stmt, err := jq.db.PrepareContext(ctx, `
		INSERT INTO excursions (excursion_id, segment, sticks_collected)
		VALUES ($1, $2, $3)
	`)
	if err != nil {
		return fmt.Errorf("prepare insert: %w", err)
	}
	jq.insertStmt = stmt

	for i := 0; i < jq.workers; i++ {
		jq.wg.Add(1)
		go jq.worker(ctx, i)
	}
	return nil
}

// AddJob enqueues a job in a concurrency-safe way and supports cancellation.
// This avoids races from shared slices and provides backpressure when the
// channel is full.
func (jq *JobQueue) AddJob(ctx context.Context, job Job) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case jq.jobs <- job:
		return nil
	}
}

// Stop stops accepting jobs and waits for workers to finish. Closing the
// channel allows workers to drain outstanding jobs before exiting.
func (jq *JobQueue) Stop() {
	jq.stopOnce.Do(func() {
		close(jq.jobs)
	})
	jq.wg.Wait()

	if jq.insertStmt != nil {
		_ = jq.insertStmt.Close()
		jq.insertStmt = nil
	}
}

func (jq *JobQueue) worker(ctx context.Context, id int) {
	defer jq.wg.Done()
	// Use a per-worker RNG to avoid contention on the global rand mutex.
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)))

	for {
		select {
		// Context allows clean shutdowns without leaking goroutines.
		case <-ctx.Done():
			log.Printf("worker %d exiting: %v", id, ctx.Err())
			return
		case job, ok := <-jq.jobs:
			if !ok {
				log.Printf("worker %d exiting", id)
				return
			}
			if err := jq.processJob(ctx, id, job, rng); err != nil {
				log.Printf("worker %d: %v", id, err)
			}
		}
	}
}

func (jq *JobQueue) processJob(ctx context.Context, workerID int, job Job, rng *rand.Rand) error {
	// Simulate work; in real systems this would be the domain-specific task.
	sleepTime := time.Duration(5+rng.Intn(100)) * time.Millisecond
	time.Sleep(sleepTime)

	sticks := rng.Intn(10)

	// Per-operation timeout keeps a single slow DB call from stalling workers.
	opCtx, cancel := context.WithTimeout(ctx, dbOpTimeout)
	defer cancel()

	if jq.insertStmt == nil {
		return errors.New("insert statement not initialized")
	}

	// Use explicit columns to avoid lossy string ID parsing and collisions.
	_, err := jq.insertStmt.ExecContext(opCtx, job.ExcursionID, job.Segment, sticks)
	if err != nil {
		return fmt.Errorf("record excursion %d.%d: %w", job.ExcursionID, job.Segment, err)
	}

	log.Printf(
		"worker %d recorded excursion %d.%d with %d sticks",
		workerID, job.ExcursionID, job.Segment, sticks,
	)
	return nil
}

func setupDatabase(ctx context.Context, db *sql.DB) error {
	opCtx, cancel := context.WithTimeout(ctx, schemaTimeout)
	defer cancel()

	_, err := db.ExecContext(opCtx, `
		CREATE TABLE IF NOT EXISTS excursions (
			-- Composite key models multi-day excursions without string ID hacks.
			excursion_id BIGINT NOT NULL,
			segment INT NOT NULL,
			sticks_collected BIGINT NOT NULL,
			-- Timestamp helps with debugging, auditability, and ordering.
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (excursion_id, segment)
		);
		-- Demo-only cleanup; production systems would not truncate like this.
		TRUNCATE TABLE excursions;
	`)
	if err != nil {
		return fmt.Errorf("setup database: %w", err)
	}
	return nil
}

// The main function serves as a demonstration/harness of the core functionality.
func main() {
	// Context is the standard way to manage cancellation in Go services.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, err := sql.Open("postgres", dbConnString)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()

	// Pool sizing keeps concurrency bounded and avoids DB overload.
	db.SetMaxOpenConns(workerCount + 2)
	db.SetMaxIdleConns(workerCount)
	db.SetConnMaxLifetime(5 * time.Minute)

	// Fail fast if the DB isn't reachable before starting workers.
	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("ping database: %v", err)
	}

	if err := setupDatabase(ctx, db); err != nil {
		log.Fatalf("setup database: %v", err)
	}

	queue := NewJobQueue(workerCount, db)
	if err := queue.StartProcessing(ctx); err != nil {
		log.Fatalf("start workers: %v", err)
	}

	// Sample data: multiple excursions with varying durations.
	excursions := []struct {
		id   int64
		days int
	}{
		{id: 1, days: 1},
		{id: 2, days: 3},
		{id: 3, days: 1},
		{id: 4, days: 2},
	}

	for _, ex := range excursions {
		for segment := 1; segment <= ex.days; segment++ {
			job := Job{
				ExcursionID: ex.id,
				Segment:     segment,
			}
			if err := queue.AddJob(ctx, job); err != nil {
				log.Printf("enqueue job %d.%d: %v", ex.id, segment, err)
			}
		}
	}

	// Clean shutdown: stop accepting work and wait for completion.
	queue.Stop()
}
