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

func runReadPointBenchmark(db *sql.DB, dbType string, readCount int, concurrency int, connString string, timeRange TimeRange) float64 {
	fmt.Printf("\n=== Starting Point Read Benchmark (%s, concurrency: %d, read-count: %d) ===\n", dbType, concurrency, readCount)

	// Define time range
	timeDiffSeconds := timeRange.maxTime.Unix() - timeRange.minTime.Unix()

	// Station IDs
	stations := []string{"st0", "st1", "st2", "st3", "st4", "st5", "st6", "st7", "st8", "st9"}

	// Start timing
	startBenchTime := time.Now()

	var wg sync.WaitGroup
	var totalReadsSuccessful int64
	var totalReadsFailed int64

	// Distribute work among workers
	readsPerWorker := readCount / concurrency
	remainder := readCount % concurrency

	for workerID := 0; workerID < concurrency; workerID++ {
		wg.Add(1)

		// Calculate how many reads this worker should perform
		workerReadCount := readsPerWorker
		if workerID < remainder {
			workerReadCount++
		}

		go func(wID int, count int) {
			defer wg.Done()
			readPointWorker(db, dbType, count, timeRange.minTime, timeDiffSeconds, stations, &totalReadsSuccessful, &totalReadsFailed, wID)
		}(workerID, workerReadCount)
	}

	// Wait for all workers to finish
	wg.Wait()

	// End timing
	duration := time.Since(startBenchTime)
	rowsPerSecond := float64(readCount) / duration.Seconds()

	fmt.Printf("\n=== Point Read Benchmark Complete ===\n")
	fmt.Printf("Total reads attempted: %d\n", readCount)
	fmt.Printf("Successful reads: %d\n", atomic.LoadInt64(&totalReadsSuccessful))
	fmt.Printf("Failed reads: %d\n", atomic.LoadInt64(&totalReadsFailed))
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

func readPointWorker(db *sql.DB, dbType string, readCount int, minTime time.Time, timeDiffSeconds int64,
	stations []string, totalReadsSuccessful *int64, totalReadsFailed *int64, workerID int) {

	// Create a worker-specific random source for thread safety
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

	for i := 0; i < readCount; i++ {
		// Select random station
		stationID := stations[rng.Intn(len(stations))]

		// Generate random timestamp aligned to 10-second boundary
		randomSeconds := rng.Int63n(timeDiffSeconds)
		// Align to 10-second boundary
		randomSeconds = (randomSeconds / 10) * 10
		timestamp := minTime.Add(time.Duration(randomSeconds) * time.Second)
		timeStr := timestamp.Format("2006-01-02T15:04:05")

		// Query for the point
		var query string
		if dbType == "postgres" {
			query = "SELECT time, id_station FROM measurements WHERE time = $1 AND id_station = $2"
		} else {
			query = "SELECT time, id_station FROM measurements WHERE time = ? AND id_station = ?"
		}
		var resultTime string
		var resultStation string
		err := db.QueryRow(query, timeStr, stationID).Scan(&resultTime, &resultStation)

		if err == sql.ErrNoRows {
			atomic.AddInt64(totalReadsFailed, 1)
		} else if err != nil {
			log.Printf("Error reading point (worker %d): %v", workerID, err)
			atomic.AddInt64(totalReadsFailed, 1)
		} else {
			// Verify the result matches what we asked for
			if resultTime == timeStr && resultStation == stationID {
				atomic.AddInt64(totalReadsSuccessful, 1)
			} else {
				atomic.AddInt64(totalReadsFailed, 1)
			}
		}

		// Report progress
		if (i+1)%10000 == 0 {
			fmt.Printf("Completed %d reads (worker %d)...\n", i+1, workerID)
		}
	}
}

func runReadIntervalBenchmark(db *sql.DB, dbType string, readCount int, concurrency int, connString string, timeRange TimeRange) float64 {
	fmt.Printf("\n=== Starting Interval Read Benchmark (%s, concurrency: %d, read-count: %d) ===\n", dbType, concurrency, readCount)

	// Define time range
	timeDiffSeconds := timeRange.maxTime.Unix() - timeRange.minTime.Unix()

	// Station IDs
	stations := []string{"st0", "st1", "st2", "st3", "st4", "st5", "st6", "st7", "st8", "st9"}

	// Start timing
	startBenchTime := time.Now()

	var wg sync.WaitGroup
	var totalRowsRead int64

	// Distribute work among workers
	readsPerWorker := readCount / concurrency
	remainder := readCount % concurrency

	for workerID := 0; workerID < concurrency; workerID++ {
		wg.Add(1)

		// Calculate how many reads this worker should perform
		workerReadCount := readsPerWorker
		if workerID < remainder {
			workerReadCount++
		}

		go func(wID int, count int) {
			defer wg.Done()
			readIntervalWorker(db, dbType, count, timeRange.minTime, timeDiffSeconds, stations, &totalRowsRead, wID)
		}(workerID, workerReadCount)
	}

	// Wait for all workers to finish
	wg.Wait()

	// End timing
	duration := time.Since(startBenchTime)
	rowsPerSecond := float64(atomic.LoadInt64(&totalRowsRead)) / duration.Seconds()

	fmt.Printf("\n=== Interval Read Benchmark Complete ===\n")
	fmt.Printf("Total interval queries: %d\n", readCount)
	fmt.Printf("Total rows scanned: %d\n", atomic.LoadInt64(&totalRowsRead))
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

func readIntervalWorker(db *sql.DB, dbType string, readCount int, minTime time.Time, timeDiffSeconds int64,
	stations []string, totalRowsRead *int64, workerID int) {

	// Create a worker-specific random source for thread safety
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

	for i := 0; i < readCount; i++ {
		// Select random station
		stationID := stations[rng.Intn(len(stations))]

		// Generate random time interval start (with 30 minutes = 1800 seconds margin from the end)
		maxStartSeconds := timeDiffSeconds - 1800
		if maxStartSeconds < 0 {
			maxStartSeconds = timeDiffSeconds / 2
		}
		randomStartSeconds := rng.Int63n(maxStartSeconds)
		startTime := minTime.Add(time.Duration(randomStartSeconds) * time.Second)
		endTime := startTime.Add(1800 * time.Second) // 30 minutes = 1800 seconds

		// Format timestamps
		startTimeStr := startTime.Format("2006-01-02T15:04:05")
		endTimeStr := endTime.Format("2006-01-02T15:04:05")

		// Build column list for averaging all sensors
		avgClauses := make([]string, numSensors)
		for j := 0; j < numSensors; j++ {
			avgClauses[j] = fmt.Sprintf("AVG(s%d)", j)
		}

		// Query to compute average across 30-minute interval
		var query string
		if dbType == "postgres" {
			query = fmt.Sprintf(
				"SELECT COUNT(*), %s FROM measurements WHERE id_station = $1 AND time >= $2 AND time <= $3",
				strings.Join(avgClauses, ", "),
			)
		} else {
			query = fmt.Sprintf(
				"SELECT COUNT(*), %s FROM measurements WHERE id_station = ? AND time >= ? AND time <= ?",
				strings.Join(avgClauses, ", "),
			)
		}

		// Execute query
		row := db.QueryRow(query, stationID, startTimeStr, endTimeStr)

		// Scan results
		var rowCount int64
		avgValues := make([]interface{}, numSensors+1)
		avgValues[0] = &rowCount
		for j := 1; j <= numSensors; j++ {
			var avgVal sql.NullFloat64
			avgValues[j] = &avgVal
		}

		err := row.Scan(avgValues...)
		if err != nil {
			log.Printf("Error reading interval (worker %d): %v", workerID, err)
			continue
		}

		atomic.AddInt64(totalRowsRead, rowCount)

		// Report progress
		if (i+1)%10000 == 0 {
			fmt.Printf("Completed %d interval reads (worker %d, last scanned %d rows)...\n", i+1, workerID, rowCount)
		}
	}
}
