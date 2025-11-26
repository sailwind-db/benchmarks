#pragma once
#include "config.h"
#include <string>

namespace rocksdb {
struct DB;
}

struct LoadResult {
  rocksdb::DB* db;
  double rows_per_second;
};

LoadResult loadFromCSV(const Config& config, const std::string& dbPath, const std::string& preset);
