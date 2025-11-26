#pragma once

#include <rocksdb/options.h>
#include <string>
#include <vector>

const int k_num_sensors = 100;

struct BenchmarkResult {
  std::string preset_name;
  std::string benchmark_name;
  double rows_per_second;
};

struct Config {
  std::string csvPath = "/media/data/repo/TSM-Bench/datasets/d1.csv";
  std::string dbPath = "./rocksdb_data";
  int loadBatchSize = 10000;
  int insertBatchSize = 10;
  int update_batch_size = 10;
  int inputBatchSize = 1000;
  int concurrency = 4;
  int report_interval = 1000000;
  bool doLoad = false;
  bool doInsert = false;
  bool doUpdate = false;
  bool do_read_point = false;
  bool do_read_interval = false;
  bool do_read_point_initial = false;
  bool do_read_interval_initial = false;

  bool major_compaction = false;
  bool profile = false;
  int insertCount = 1000000;
  int update_count = 100000;
  int read_point_count = 1000000;
  int read_interval_count = 100000;

  std::vector<std::string> presets = {"default"};
  std::string run_name;
  std::string report_path;
};

rocksdb::Options createRocksDBOptions(const Config& config, const std::string& preset);
void parseArgs(int argc, char* argv[], Config& config);
