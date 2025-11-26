package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"time"
)

const (
	numStations = 10
	numSensors  = 100
	numColumns  = 102 // time + id_station + 100 sensors
	rowSize     = 923
)

func main() {
	size := flag.Int64("size", 0, "Total size of dataset in bytes")
	flag.Parse()

	if *size <= 0 {
		fmt.Fprintln(os.Stderr, "Error: --size must be a positive number")
		os.Exit(1)
	}

	// Calculate approximate number of rows needed
	headerSize := int64(len("time,id_station,"))
	for i := 0; i < numSensors; i++ {
		headerSize += int64(len(fmt.Sprintf("s%d", i)))
		if i < numSensors-1 {
			headerSize++
		}
	}
	headerSize++ // newline

	availableSize := *size - headerSize
	if availableSize < 0 {
		availableSize = 0
	}

	numRows := availableSize / rowSize
	rowsPerStation := numRows / numStations

	writer := csv.NewWriter(os.Stdout)
	defer writer.Flush()

	// Write header
	header := make([]string, numColumns)
	header[0] = "time"
	header[1] = "id_station"
	for i := 0; i < numSensors; i++ {
		header[i+2] = fmt.Sprintf("s%d", i)
	}
	if err := writer.Write(header); err != nil {
		fmt.Fprintf(os.Stderr, "Error writing header: %v\n", err)
		os.Exit(1)
	}

	// Seed random number generator
	rand.Seed(time.Now().UnixNano())

	// Initial timestamp: 2025-01-01T00:00:00
	startTime := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	// Generate data for each station
	for station := 0; station < numStations; station++ {
		stationID := fmt.Sprintf("st%d", station)
		currentTime := startTime

		var delta int64 = 0
		if int64(station) < numRows%numStations {
			delta = 1
		}

		for row := int64(0); row < rowsPerStation+delta; row++ {
			record := make([]string, numColumns)
			record[0] = currentTime.Format("2006-01-02T15:04:05")
			record[1] = stationID

			// Generate random sensor values (0.0 to 1.0 with 6 decimal places)
			for i := 0; i < numSensors; i++ {
				record[i+2] = fmt.Sprintf("%.6f", rand.Float64())
			}

			if err := writer.Write(record); err != nil {
				fmt.Fprintf(os.Stderr, "Error writing record: %v\n", err)
				os.Exit(1)
			}

			// Increment timestamp by 10 seconds
			currentTime = currentTime.Add(10 * time.Second)
		}
	}
}
