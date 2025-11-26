#include "rocksdb_update.h"
#include "common.h"
#include "config.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <random>
#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

void update_benchmark_worker(rocksdb::DB* db,
                              int update_count,
                              int batch_size,
                              int64_t min_time,
                              int64_t time_diff_seconds,
                              const std::vector<std::string>& stations,
                              std::atomic<int64_t>& total_rows_updated,
                              int worker_id,
                              int report_interval) {
  std::mt19937_64 rng(std::chrono::high_resolution_clock::now().time_since_epoch().count() + worker_id);
  std::uniform_int_distribution<int64_t> time_dist(0, time_diff_seconds - 600);
  std::uniform_int_distribution<size_t> station_dist(0, stations.size() - 1);
  std::uniform_int_distribution<int> sensor_dist(0, k_num_sensors - 1);
  std::uniform_int_distribution<int> sign_dist(0, 1);

  int batch_count = 0;
  int64_t local_rows_updated = 0;

  std::vector<std::unique_ptr<std::string>> keys;
  std::vector<std::unique_ptr<double[]>> sensor_values;
  int buf_index = 0;

  // Create WriteBatch for batched updates
  rocksdb::WriteBatch write_batch;
  int write_batch_count = 0;

  for (int i = 0; i < update_count; i++) {
    // Select random station
    std::string station_id = stations[station_dist(rng)];

    // Generate random time interval start (with 600 seconds margin from the end)
    int64_t random_start_seconds = time_dist(rng);
    int64_t start_timestamp = min_time + random_start_seconds;
    int64_t end_timestamp = start_timestamp + 600;

    // Format timestamps
    time_t start_t = start_timestamp;
    time_t end_t = end_timestamp;
    std::string start_time_str = time_to_string(start_t);
    std::string end_time_str = time_to_string(end_t);

    // Select 10 random sensors to update
    std::vector<int> all_sensors(k_num_sensors);
    for (int j = 0; j < k_num_sensors; j++) {
      all_sensors[j] = j;
    }
    std::shuffle(all_sensors.begin(), all_sensors.end(), rng);
    std::vector<int> sensors_to_update(all_sensors.begin(), all_sensors.begin() + 10);

    // Iterate through all keys in the time range for this station
    std::string start_key = makeKey(start_time_str, station_id);
    std::string end_key = makeKey(end_time_str, station_id);

    rocksdb::ReadOptions read_options;
    rocksdb::Iterator* it = db->NewIterator(read_options);
    for (it->Seek(start_key); it->Valid(); it->Next()) {
      rocksdb::Slice key = it->key();
      if (key.compare(rocksdb::Slice(end_key)) > 0) {
        break;
      }
     
      const char* pos = std::find(key.data(), key.data() + key.size(), '|');
      if (pos == key.data() + key.size()) {
        std::cerr << "Malformed key without '|': " << key.ToString() << std::endl;
        continue;
      }
      rocksdb::Slice station_slice(pos + 1, key.size() - (pos + 1 - key.data()));
      assert(station_slice[0] == 's' && station_slice[1] == 't' &&
        (station_slice.size() == 3 || (station_slice.size() == 4 && station_slice[2] == '1' && station_slice[3] == '0')));
      if (station_slice.size() != station_id.size() ||
        strncmp(station_slice.data(), station_id.data(), station_id.size()) != 0) {
        
        continue;  // Different station
      }

      if (buf_index >= std::ssize(keys)) {
        keys.push_back(std::make_unique<std::string>());
      }
      if (buf_index >= std::ssize(sensor_values)) {
        sensor_values.push_back(std::make_unique<double[]>(k_num_sensors));
      }

      *keys[buf_index] = key.ToString();

      rocksdb::Slice value_slice = it->value();
      parseValueBinary(value_slice.data(), value_slice.size(), &sensor_values[buf_index][0], k_num_sensors);

      // Update the selected sensors
      for (int sensor_num : sensors_to_update) {
        if (sensor_num < k_num_sensors) {
          double delta = sign_dist(rng) == 0 ? -0.1 : 0.1;
          sensor_values[buf_index][sensor_num] += delta;
        }
      }

      // Add to write batch
      write_batch.Put(*keys[buf_index], rocksdb::Slice(reinterpret_cast<const char*>(&sensor_values[buf_index][0]), k_num_sensors * sizeof(double)));
      write_batch_count++;

      // Commit batch if we reach batch_size
      if (batch_size > 0 && write_batch_count >= batch_size) {
        rocksdb::Status status = db->Write(rocksdb::WriteOptions(), &write_batch);
        if (!status.ok()) {
          std::cerr << "Error writing batch: " << status.ToString() << std::endl;
          delete it;
          return;
        }
        write_batch.Clear();
        write_batch_count = 0;
        buf_index = 0;
      }

      local_rows_updated++;
    }

    // Commit any remaining items in the batch
    if (write_batch_count > 0) {
      rocksdb::Status status = db->Write(rocksdb::WriteOptions(), &write_batch);
      if (!status.ok()) {
        std::cerr << "Error writing final batch: " << status.ToString() << std::endl;
      }
    
      write_batch.Clear();
      buf_index = 0;
    }

    delete it;

    batch_count++;

    // Report progress
    if ((i + 1) % report_interval == 0) {
      std::cout << time_string() << "Executed " << (i + 1) << " updates (worker " << worker_id << ")..." << std::endl;
    }
  }

  total_rows_updated.fetch_add(local_rows_updated);
}

double run_update_benchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range) {
  std::cout << "\n" << time_string() << "=== Starting UPDATE Benchmark (concurrency: " << config.concurrency
            << ", update-count: " << config.update_count
            << ", update-batch-size: " << config.update_batch_size << ") ===" << std::endl;

  // Use time range from database
  int64_t time_diff_seconds = time_range.max_time_seconds - time_range.min_time_seconds;

  // Station IDs
  std::vector<std::string> stations = {"st0", "st1", "st2", "st3", "st4",
                                       "st5", "st6", "st7", "st8", "st9"};

  // Start timing
  auto start_time = std::chrono::high_resolution_clock::now();

  std::vector<std::thread> workers;
  std::atomic<int64_t> total_rows_updated{0};

  // Distribute work among workers
  int updates_per_worker = config.update_count / config.concurrency;
  int remainder = config.update_count % config.concurrency;

  for (int worker_id = 0; worker_id < config.concurrency; worker_id++) {
    int worker_update_count = updates_per_worker;
    if (worker_id < remainder) {
      worker_update_count++;
    }

    workers.emplace_back(update_benchmark_worker, db, worker_update_count,
                        config.update_batch_size, time_range.min_time_seconds, time_diff_seconds,
                        std::cref(stations), std::ref(total_rows_updated), worker_id, config.report_interval);
  }

  // Wait for all workers to finish
  for (auto& worker : workers) {
    worker.join();
  }

  // End timing
  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

  double seconds = duration.count() / 1000.0;
  double rows_per_second = total_rows_updated.load() / seconds;

  std::cout << "\n" << time_string() << "=== UPDATE Benchmark Complete ===" << std::endl;
  std::cout << time_string() << "Total updates executed: " << config.update_count << std::endl;
  std::cout << time_string() << "Total rows updated: " << total_rows_updated.load() << std::endl;
  std::cout << time_string() << "Time taken: " << std::fixed << std::setprecision(2) << seconds << "s" << std::endl;
  std::cout << time_string() << "Rows per second: " << std::fixed << std::setprecision(2)
            << rows_per_second << std::endl;

  // Get database size
  uint64_t db_size = 0;
  db->GetAggregatedIntProperty("rocksdb.total-sst-files-size", &db_size);
  std::cout << time_string() << "Database size: " << std::fixed << std::setprecision(2)
            << (db_size / (1024.0 * 1024.0)) << " MB" << std::endl;

  return rows_per_second;
}
