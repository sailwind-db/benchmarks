package main

import (
	"database/sql"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func runUpdateBenchmark(db *sql.DB, dbType string, updateCount int, transactionBatchSize int, concurrency int, connString string, timeRange TimeRange) float64 {
	fmt.Printf("\n=== Starting UPDATE Benchmark (%s, concurrency: %d, update-count: %d, update-batch-size: %d) ===\n", dbType, concurrency, updateCount, transactionBatchSize)

	// Define time range
	timeDiffSeconds := timeRange.maxTime.Unix() - timeRange.minTime.Unix()

	// Start timing
	startBenchTime := time.Now()

	var wg sync.WaitGroup
	var totalRowsUpdated int64

	// Distribute work among workers
	updatesPerWorker := updateCount / concurrency
	remainder := updateCount % concurrency

	for workerID := 0; workerID < concurrency; workerID++ {
		wg.Add(1)

		// Calculate how many updates this worker should perform
		workerUpdateCount := updatesPerWorker
		if workerID < remainder {
			workerUpdateCount++
		}

		go func(wID int, count int) {
			defer wg.Done()
			updateBenchmarkWorker(db, dbType, count, transactionBatchSize, timeRange.minTime, timeDiffSeconds, stations, &totalRowsUpdated, wID)
		}(workerID, workerUpdateCount)
	}

	// Wait for all workers to finish
	wg.Wait()

	// End timing
	duration := time.Since(startBenchTime)
	rowsPerSecond := float64(atomic.LoadInt64(&totalRowsUpdated)) / duration.Seconds()

	fmt.Printf("\n=== UPDATE Benchmark Complete ===\n")
	fmt.Printf("Total updates executed: %d\n", updateCount)
	fmt.Printf("Total rows updated: %d\n", atomic.LoadInt64(&totalRowsUpdated))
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

func updateBenchmarkWorker(db *sql.DB, dbType string, updateCount int, transactionBatchSize int,
	minTime time.Time, timeDiffSeconds int64, stations []string, totalRowsUpdated *int64, workerID int) {

	var tx *sql.Tx
	var err error

	// Create a worker-specific random source for thread safety
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

	// Helper function to begin a new transaction
	beginTx := func() error {
		tx, err = db.Begin()
		if err != nil {
			return err
		}
		return nil
	}

	// Helper function to commit transaction
	commitTx := func() error {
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
	for i := 0; i < updateCount; i++ {
		// Select random station
		stationID := stations[rng.Intn(len(stations))]

		// Generate random time interval start (with 600 seconds margin from the end)
		maxStartSeconds := timeDiffSeconds - 600
		randomStartSeconds := rng.Int63n(maxStartSeconds)
		startTime := minTime.Add(time.Duration(randomStartSeconds) * time.Second)
		endTime := startTime.Add(600 * time.Second)

		// Format timestamps
		startTimeStr := startTime.Format("2006-01-02T15:04:05")
		endTimeStr := endTime.Format("2006-01-02T15:04:05")

		// Select 10 random sensors to update
		allSensors := make([]int, numSensors)
		for j := 0; j < numSensors; j++ {
			allSensors[j] = j
		}
		// Shuffle and take first 10
		rng.Shuffle(len(allSensors), func(i, j int) {
			allSensors[i], allSensors[j] = allSensors[j], allSensors[i]
		})
		sensorsToUpdate := allSensors[:10]

		// Build UPDATE statement dynamically
		setClauses := make([]string, len(sensorsToUpdate))
		for idx, sensorNum := range sensorsToUpdate {
			// Randomly increment or decrement by 0.1
			delta := 0.1
			if rng.Intn(2) == 0 {
				delta = -0.1
			}

			setClauses[idx] = fmt.Sprintf("s%d = s%d + %.1f", sensorNum, sensorNum, delta)
		}

		// Generate WHERE clause with correct placeholders
		var updateSQL string
		if dbType == "postgres" {
			updateSQL = fmt.Sprintf(
				"UPDATE measurements SET %s WHERE id_station = $1 AND time >= $2 AND time <= $3",
				strings.Join(setClauses, ", "),
			)
		} else {
			updateSQL = fmt.Sprintf(
				"UPDATE measurements SET %s WHERE id_station = ? AND time >= ? AND time <= ?",
				strings.Join(setClauses, ", "),
			)
		}

		result, err := tx.Exec(updateSQL, stationID, startTimeStr, endTimeStr)
		if err != nil {
			log.Fatalf("Error updating rows: %v", err)
		}

		// Get number of rows affected
		rowsAffected, _ := result.RowsAffected()
		atomic.AddInt64(totalRowsUpdated, rowsAffected)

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
		if (i+1)%10000 == 0 {
			fmt.Printf("Executed %d updates (worker %d)...\n", i+1, workerID)
		}
	}

	// Commit final transaction
	if err := commitTx(); err != nil {
		log.Fatal(err)
	}
}
