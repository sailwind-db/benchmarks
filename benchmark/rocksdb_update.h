#pragma once

#include "config.h"
#include "common.h"

namespace rocksdb {
class DB;
}

double run_update_benchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range);
