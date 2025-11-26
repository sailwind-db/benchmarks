package main

import (
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func createTable(db *sql.DB, dbType string) {
	// Drop table if exists (for PostgreSQL)
	if dbType == "postgres" {
		_, err := db.Exec("DROP TABLE IF EXISTS measurements")
		if err != nil {
			log.Fatalf("Error dropping table: %v", err)
		}
	}

	// Generate column definitions for s0-s99
	sensorCols := make([]string, numSensors)
	dataType := "REAL"
	if dbType == "postgres" {
		dataType = "DOUBLE PRECISION"
	}

	for i := 0; i < numSensors; i++ {
		sensorCols[i] = fmt.Sprintf("s%d %s", i, dataType)
	}

	timeType := "TEXT"

	createTableSQL := fmt.Sprintf(`
		CREATE TABLE measurements (
			time %s,
			id_station TEXT,
			%s,
			PRIMARY KEY (time, id_station)
		)
	`, timeType, strings.Join(sensorCols, ",\n\t\t\t"))

	_, err := db.Exec(createTableSQL)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Table created successfully")
}

func insertWorker(db *sql.DB, insertSQL string, batchChan <-chan rowBatch, transactionBatchSize int, totalRowsInserted *int64) {
	var tx *sql.Tx
	var stmt *sql.Stmt
	var err error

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

	for batch := range batchChan {
		for _, record := range batch.rows {
			// Convert record to interface slice for Exec
			args := make([]interface{}, len(record))
			for i, v := range record {
				args[i] = v
			}

			_, err = stmt.Exec(args...)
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
		}

		// Update total count and report progress
		totalRows := atomic.AddInt64(totalRowsInserted, int64(len(batch.rows)))
		if totalRows%100000 < int64(len(batch.rows)) || totalRows%100000 == 0 {
			fmt.Printf("Loaded %d rows...\n", totalRows)
		}
	}

	// Commit final transaction
	if err := commitTx(); err != nil {
		log.Fatal(err)
	}
}

type LoadResult struct {
	db            *sql.DB
	rowsPerSecond float64
}

func loadFromCSV(dbType string, dbPath string, pgURL string, csvPath string, transactionBatchSize int, inputBatchSize int, concurrency int) LoadResult {
	var db *sql.DB
	var err error

	// Open database based on type
	if dbType == "sqlite" {
		// Remove existing database if present
		os.Remove(dbPath)
		db, err = sql.Open("sqlite3", dbPath)
	} else {
		db, err = sql.Open("pgx", pgURL)
	}

	if err != nil {
		log.Fatal(err)
	}

	// Create table schema
	createTable(db, dbType)
	fmt.Printf("\n=== Starting CSV Load (%s, concurrency: %d, input-batch-size: %d, load-batch-size: %d) ===\n", dbType, concurrency, inputBatchSize, transactionBatchSize)

	// Open CSV file
	file, err := os.Open(csvPath)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	reader := csv.NewReader(file)

	// Read and skip header
	_, err = reader.Read()
	if err != nil {
		log.Fatal(err)
	}

	insertSQL := fmt.Sprintf("INSERT INTO measurements VALUES (%s)", makePlaceholders(dbType, numSensors+2))

	// Start timing
	startTime := time.Now()

	// Create one non-buffered channel per worker for round-robin distribution
	batchChans := make([]chan rowBatch, concurrency)
	for i := 0; i < concurrency; i++ {
		batchChans[i] = make(chan rowBatch)
	}

	var wg sync.WaitGroup
	var totalRowsInserted int64

	// Start worker goroutines, each with its own channel
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			insertWorker(db, insertSQL, batchChans[workerID], transactionBatchSize, &totalRowsInserted)
		}(i)
	}

	// Read CSV and distribute batches in round-robin fashion
	batchID := 0
	currentBatch := make([][]string, 0, inputBatchSize)

	for {
		record, err := reader.Read()
		if err == io.EOF {
			// Send remaining batch if any
			if len(currentBatch) > 0 {
				workerID := batchID % concurrency
				batchChans[workerID] <- rowBatch{rows: currentBatch, id: batchID}
				batchID++
			}
			break
		}
		if err != nil {
			log.Fatal(err)
		}

		// Add record to current batch
		currentBatch = append(currentBatch, record)

		if len(currentBatch) >= inputBatchSize {
			// Send batch to workers in round-robin fashion
			workerID := batchID % concurrency
			batchChans[workerID] <- rowBatch{rows: currentBatch, id: batchID}
			batchID++
			currentBatch = make([][]string, 0, inputBatchSize)
		}
	}

	// Close all channels and wait for workers to finish
	for i := 0; i < concurrency; i++ {
		close(batchChans[i])
	}
	wg.Wait()

	// End timing
	duration := time.Since(startTime)

	rowCount := atomic.LoadInt64(&totalRowsInserted)
	rowsPerSecond := float64(rowCount) / duration.Seconds()

	fmt.Printf("\n=== CSV Loading Complete ===\n")
	fmt.Printf("Total rows inserted: %d\n", rowCount)
	fmt.Printf("Time taken: %v\n", duration)
	fmt.Printf("Rows per second: %.2f\n", rowsPerSecond)

	return LoadResult{db: db, rowsPerSecond: rowsPerSecond}
}
