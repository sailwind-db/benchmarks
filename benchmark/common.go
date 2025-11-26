package main

import (
	"database/sql"
	"encoding/csv"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"
	"time"
)

var stations []string = []string{"st0", "st1", "st2", "st3", "st4", "st5", "st6", "st7", "st8", "st9"}

const numSensors int = 100

type TimeRange struct {
	minTime time.Time
	maxTime time.Time
}

type BenchmarkResult struct {
	presetName    string
	benchmarkName string
	rowsPerSecond float64
}

func getTimeRangeFromDB(dbType string, db *sql.DB) TimeRange {
	var minTimeStr, maxTimeStr string

	// Get minimum time
	err := db.QueryRow("SELECT MIN(time) FROM measurements").Scan(&minTimeStr)
	if err != nil {
		log.Fatalf("Error getting min time: %v", err)
	}

	// Get maximum time
	err = db.QueryRow("SELECT MAX(time) FROM measurements").Scan(&maxTimeStr)
	if err != nil {
		log.Fatalf("Error getting max time: %v", err)
	}

	parseFormatNanos := "2006-01-02T15:04:05.999999999"

	// Parse times (handle both with and without nanoseconds)
	minTime, err := time.Parse(parseFormatNanos, minTimeStr)
	if err != nil {
		minTime, err = time.Parse("2006-01-02T15:04:05", minTimeStr)
		if err != nil {
			log.Fatalf("Error parsing min time: %v", err)
		}
	}

	maxTime, err := time.Parse(parseFormatNanos, maxTimeStr)
	if err != nil {
		maxTime, err = time.Parse("2006-01-02T15:04:05", maxTimeStr)
		if err != nil {
			log.Fatalf("Error parsing max time: %v", err)
		}
	}

	return TimeRange{minTime: minTime, maxTime: maxTime}
}

func writeCSVReport(reportPath string, runName string, results []BenchmarkResult) error {
	// Check if file exists to determine if we need to write header
	fileExists := false
	if _, err := os.Stat(reportPath); err == nil {
		fileExists = true
	}

	// Open file in append mode
	file, err := os.OpenFile(reportPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("could not open report file: %v", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// Write header only if file is new
	if !fileExists {
		if err := writer.Write([]string{"run_name", "preset", "benchmark", "rows_per_second"}); err != nil {
			return fmt.Errorf("error writing CSV header: %v", err)
		}
	}

	// Write results
	for _, result := range results {
		record := []string{
			runName,
			result.presetName,
			result.benchmarkName,
			fmt.Sprintf("%.2f", result.rowsPerSecond),
		}
		if err := writer.Write(record); err != nil {
			return fmt.Errorf("error writing CSV record: %v", err)
		}
	}

	return nil
}

// makePlaceholders generates SQL placeholders based on database type
// For SQLite: ?, ?, ?
// For PostgreSQL: $1, $2, $3
func makePlaceholders(dbType string, count int) string {
	placeholders := make([]string, count)
	if dbType == "postgres" {
		for i := 0; i < count; i++ {
			placeholders[i] = fmt.Sprintf("$%d", i+1)
		}
	} else {
		for i := 0; i < count; i++ {
			placeholders[i] = "?"
		}
	}
	return strings.Join(placeholders, ", ")
}

// getDBSize returns the database size in bytes
func getDBSize(db *sql.DB, dbType string, connString string) (int64, error) {
	if dbType == "sqlite" {
		dbInfo, err := os.Stat(connString)
		if err != nil {
			return 0, err
		}
		return dbInfo.Size(), nil
	} else {
		// PostgreSQL: extract database name from connection string and query pg_database_size
		var size int64
		err := db.QueryRow("SELECT pg_database_size(current_database())").Scan(&size)
		return size, err
	}
}

// ensurePostgresDB creates the PostgreSQL database if it doesn't exist
// Returns the database name extracted from the connection string
func ensurePostgresDB(pgURL string) (string, error) {
	// Parse the connection string to extract database name
	parsedURL, err := url.Parse(pgURL)
	if err != nil {
		return "", fmt.Errorf("failed to parse PostgreSQL URL: %v", err)
	}

	// Extract database name from path (remove leading slash)
	dbName := strings.TrimPrefix(parsedURL.Path, "/")
	if dbName == "" {
		dbName = "benchmark"
	}

	// Build connection string to 'postgres' database
	parsedURL.Path = "/postgres"
	postgresURL := parsedURL.String()

	// Connect to 'postgres' database
	db, err := sql.Open("pgx", postgresURL)
	if err != nil {
		return "", fmt.Errorf("failed to connect to postgres database: %v", err)
	}
	defer db.Close()

	// Check if database exists
	var exists bool
	err = db.QueryRow("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)", dbName).Scan(&exists)
	if err != nil {
		return "", fmt.Errorf("failed to check if database exists: %v", err)
	}

	if !exists {
		fmt.Printf("Database '%s' does not exist. Creating it...\n", dbName)
		// CREATE DATABASE cannot be executed in a transaction, so we use Exec directly
		_, err = db.Exec(fmt.Sprintf("CREATE DATABASE %s", dbName))
		if err != nil {
			return "", fmt.Errorf("failed to create database: %v", err)
		}
		fmt.Printf("Database '%s' created successfully.\n", dbName)
	} else {
		fmt.Printf("Database '%s' already exists.\n", dbName)
	}

	return dbName, nil
}
