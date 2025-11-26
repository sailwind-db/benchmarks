
#include "config.h"
#include "common.h"

namespace rocksdb {
class DB;
}

double runInsertBenchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range);
