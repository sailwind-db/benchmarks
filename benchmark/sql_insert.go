package main

import (
	"database/sql"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type rowBatch struct {
	rows [][]string
	id   int
}

func runInsertBenchmark(db *sql.DB, dbType string, insertCount int, transactionBatchSize int, concurrency int, connString string, timeRange TimeRange) float64 {
	fmt.Printf("\n=== Starting INSERT Benchmark (%s, concurrency: %d, insert-count: %d, insert-batch-size: %d) ===\n", dbType, concurrency, insertCount, transactionBatchSize)

	// Prepare insert statement with placeholders for all 102 columns
	insertSQL := fmt.Sprintf("INSERT INTO measurements VALUES (%s)", makePlaceholders(dbType, numSensors+2))

	// Define time range
	timeDiff := timeRange.maxTime.Unix() - timeRange.minTime.Unix()

	// Station IDs
	// Start timing
	startBenchTime := time.Now()

	var wg sync.WaitGroup
	var totalRowsInserted int64

	// Distribute work among workers
	rowsPerWorker := insertCount / concurrency
	remainder := insertCount % concurrency

	for workerID := 0; workerID < concurrency; workerID++ {
		wg.Add(1)

		// Calculate how many rows this worker should insert
		workerInsertCount := rowsPerWorker
		if workerID < remainder {
			workerInsertCount++
		}

		go func(wID int, count int) {
			defer wg.Done()
			insertBenchmarkWorker(db, insertSQL, count, transactionBatchSize, timeRange.minTime, timeDiff, stations, &totalRowsInserted, wID)
		}(workerID, workerInsertCount)
	}

	// Wait for all workers to finish
	wg.Wait()

	// End timing
	duration := time.Since(startBenchTime)
	rowsPerSecond := float64(insertCount) / duration.Seconds()

	fmt.Printf("\n=== INSERT Benchmark Complete ===\n")
	fmt.Printf("Total rows inserted: %d\n", atomic.LoadInt64(&totalRowsInserted))
	fmt.Printf("Time taken: %v\n", duration)
	fmt.Printf("Rows per second: %.2f\n", rowsPerSecond)
	fmt.Printf("Database size: ")

	// Get database size
	size, err := getDBSize(db, dbType, connString)
	if err == nil {
		fmt.Printf("%.2f MB\n", float64(size)/(1024*1024))
	} else {
		fmt.Printf("error: %v\n", err)
	}

	return rowsPerSecond
}

func insertBenchmarkWorker(db *sql.DB, insertSQL string, insertCount int, transactionBatchSize int,
	minTime time.Time, timeDiff int64, stations []string, totalRowsInserted *int64, workerID int) {

	var tx *sql.Tx
	var stmt *sql.Stmt
	var err error

	// Create a worker-specific random source for thread safety
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

	// Helper function to begin a new transaction
	beginTx := func() error {
		tx, err = db.Begin()
		if err != nil {
			return err
		}
		stmt, err = tx.Prepare(insertSQL)
		if err != nil {
			return err
		}
		return nil
	}

	// Helper function to commit transaction
	commitTx := func() error {
		if stmt != nil {
			stmt.Close()
			stmt = nil
		}
		if tx != nil {
			err := tx.Commit()
			tx = nil
			return err
		}
		return nil
	}

	// Start first transaction
	if err := beginTx(); err != nil {
		log.Fatal(err)
	}

	batchCount := 0
	for i := 0; i < insertCount; i++ {
		// Generate random timestamp with nanosecond precision
		randomSeconds := rng.Int63n(timeDiff)
		randomNanos := rng.Int63n(1000000000) // 0 to 999,999,999 nanoseconds
		timestamp := minTime.Add(time.Duration(randomSeconds)*time.Second + time.Duration(randomNanos)*time.Nanosecond)
		timeStr := timestamp.Format("2006-01-02T15:04:05.000000000")

		// Generate random station
		stationID := stations[rng.Intn(len(stations))]

		// Build args slice
		args := make([]interface{}, 102)
		args[0] = timeStr
		args[1] = stationID

		// Generate random sensor values in [0, 1)
		for j := 2; j < 102; j++ {
			args[j] = rng.Float64()
		}

		_, err := stmt.Exec(args...)
		if err != nil {
			log.Fatalf("Error inserting row: %v", err)
		}

		batchCount++

		// Check if we need to commit and start a new transaction
		if transactionBatchSize > 0 && batchCount >= transactionBatchSize {
			if err := commitTx(); err != nil {
				log.Fatal(err)
			}
			if err := beginTx(); err != nil {
				log.Fatal(err)
			}
			batchCount = 0
		}

		// Report progress
		totalRows := atomic.AddInt64(totalRowsInserted, 1)
		if totalRows%100000 == 0 {
			fmt.Printf("Inserted %d rows...\n", totalRows)
		}
	}

	// Commit final transaction
	if err := commitTx(); err != nil {
		log.Fatal(err)
	}
}
