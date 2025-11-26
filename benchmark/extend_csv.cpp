#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define MAX_LINE_SIZE 8192
#define NUM_STATIONS 10

struct range {
  const char* start;
  const char* end;
};

time_t parse_timestamp(const char* time_str) {
  struct tm tm = {};
  sscanf(time_str, "%d-%d-%dT%d:%d:%d",
         &tm.tm_year, &tm.tm_mon, &tm.tm_mday,
         &tm.tm_hour, &tm.tm_min, &tm.tm_sec);

  tm.tm_year -= 1900;
  tm.tm_mon -= 1;
  tm.tm_isdst = -1;

  return timegm(&tm);
}

void format_timestamp(time_t t, char* buffer, size_t bufsize) {
  struct tm tm;
  gmtime_r(&t, &tm);
  snprintf(buffer, bufsize, "%04d-%02d-%02dT%02d:%02d:%02d",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
           tm.tm_hour, tm.tm_min, tm.tm_sec);
}

range get_first_field(const char* line) {
  range r;
  r.start = line;
  r.end = strchr(line, ',');
  if (r.end == NULL) {
    r.end = line + strlen(line);
  }
  return r;
}

range get_second_field(const char* line) {
  const char* first_comma = strchr(line, ',');
  if (first_comma == NULL) {
    range r = {line + strlen(line), line + strlen(line)};
    return r;
  }

  range r;
  r.start = first_comma + 1;
  r.end = strchr(r.start, ',');
  if (r.end == NULL) {
    r.end = line + strlen(line);
  }
  return r;
}

int parse_station_id(const char* station_str) {
  if (station_str[0] == 's' && station_str[1] == 't' &&
      station_str[2] >= '0' && station_str[2] <= '9') {
    return station_str[2] - '0';
  }
  return -1;
}

const char* get_rest_after_first_comma(const char* line) {
  const char* comma = strchr(line, ',');
  return comma ? comma : (line + strlen(line));
}

long count_data_rows(FILE* fp) {
  long count = 0;
  char line[MAX_LINE_SIZE];

  if (fgets(line, sizeof(line), fp) == NULL) {
    return 0;
  }

  while (fgets(line, sizeof(line), fp) != NULL) {
    if (line[0] != '\0' && line[0] != '\n') {
      count++;
    }
  }

  return count;
}

void get_last_timestamps_per_station(FILE* fp, time_t* station_timestamps) {
  char line[MAX_LINE_SIZE];
  char station_str[16];

  for (int i = 0; i < NUM_STATIONS; i++) {
    station_timestamps[i] = 0;
  }

  if (fgets(line, sizeof(line), fp) == NULL) {
    return;
  }

  while (fgets(line, sizeof(line), fp) != NULL) {
    if (line[0] == '\0' || line[0] == '\n') {
      continue;
    }

    range time_field = get_first_field(line);
    range station_field = get_second_field(line);

    size_t time_len = time_field.end - time_field.start;
    size_t station_len = station_field.end - station_field.start;

    if (time_len >= 19 && station_len < sizeof(station_str)) {
      char time_str[64];
      memcpy(time_str, time_field.start, time_len);
      time_str[time_len] = '\0';

      memcpy(station_str, station_field.start, station_len);
      station_str[station_len] = '\0';

      int station_id = parse_station_id(station_str);
      if (station_id >= 0 && station_id < NUM_STATIONS) {
        time_t t = parse_timestamp(time_str);
        if (t > station_timestamps[station_id]) {
          station_timestamps[station_id] = t;
        }
      }
    }
  }
}

void seek_to_first_data_row(FILE* fp) {
  char line[MAX_LINE_SIZE];
  rewind(fp);
  if (fgets(line, sizeof(line), fp) == NULL) {
    fprintf(stderr, "Error: Cannot read header\n");
    exit(1);
    return;
  }
}

int main(int argc, char* argv[]) {
  if (argc < 4) {
    fprintf(stderr, "Usage: %s <input.csv> <output.csv> <rows_to_add>\n", argv[0]);
    fprintf(stderr, "Example: %s d1.csv d1_extended.csv 1000000\n", argv[0]);
    return 1;
  }

  const char* input_path = argv[1];
  const char* output_path = argv[2];
  long rows_to_add = atol(argv[3]);

  printf("Reading input file: %s\n", input_path);

  FILE* input = fopen(input_path, "r");
  if (input == NULL) {
    fprintf(stderr, "Error: Cannot open input file: %s\n", input_path);
    return 1;
  }

  char header[MAX_LINE_SIZE];
  if (fgets(header, sizeof(header), input) == NULL) {
    fprintf(stderr, "Error: Cannot read header\n");
    fclose(input);
    return 1;
  }

  size_t header_len = strlen(header);
  if (header_len > 0 && header[header_len - 1] == '\n') {
    header[header_len - 1] = '\0';
  }

  printf("Header: %s\n", header);

  printf("Counting data rows...\n");
  long original_rows = count_data_rows(input);
  printf("Read %ld data rows\n", original_rows);

  if (original_rows == 0) {
    fprintf(stderr, "Error: No data rows found\n");
    fclose(input);
    return 1;
  }

  rewind(input);
  time_t station_timestamps[NUM_STATIONS];
  get_last_timestamps_per_station(input, station_timestamps);

  printf("Last timestamps per station:\n");
  for (int i = 0; i < NUM_STATIONS; i++) {
    char time_str[64];
    format_timestamp(station_timestamps[i], time_str, sizeof(time_str));
    printf("  st%d: %s\n", i, time_str);
  }

  time_t next_timestamps[NUM_STATIONS];
  for (int i = 0; i < NUM_STATIONS; i++) {
    next_timestamps[i] = station_timestamps[i] + 10;
  }

  FILE* output = fopen(output_path, "w");
  if (output == NULL) {
    fprintf(stderr, "Error: Cannot open output file: %s\n", output_path);
    fclose(input);
    return 1;
  }

  fprintf(output, "%s\n", header);

  printf("Writing original %ld rows...\n", original_rows);
  seek_to_first_data_row(input);

  char line[MAX_LINE_SIZE];
  while (fgets(line, sizeof(line), input) != NULL) {
    if (line[0] != '\0' && line[0] != '\n') {
      fputs(line, output);
    }
  }

  printf("Extending with %ld new rows...\n", rows_to_add);

  seek_to_first_data_row(input);
  char timestamp_buf[64];
  char station_str[16];

  for (long i = 0; i < rows_to_add; i++) {
    if (fgets(line, sizeof(line), input) == NULL) {
      seek_to_first_data_row(input);
      if (fgets(line, sizeof(line), input) == NULL) {
        fprintf(stderr, "Error: Cannot read data row\n");
        break;
      }
    }

    if (line[0] == '\0' || line[0] == '\n') {
      i--;
      continue;
    }

    range station_field = get_second_field(line);
    size_t station_len = station_field.end - station_field.start;

    if (station_len >= sizeof(station_str)) {
      fprintf(stderr, "Error: Station field too long\n");
      continue;
    }

    memcpy(station_str, station_field.start, station_len);
    station_str[station_len] = '\0';

    int station_id = parse_station_id(station_str);
    if (station_id < 0 || station_id >= NUM_STATIONS) {
      fprintf(stderr, "Error: Invalid station ID: %s\n", station_str);
      i--;
      continue;
    }

    const char* rest_of_line = get_rest_after_first_comma(line);

    format_timestamp(next_timestamps[station_id], timestamp_buf, sizeof(timestamp_buf));

    fprintf(output, "%s%s", timestamp_buf, rest_of_line);

    size_t len = strlen(rest_of_line);
    if (len > 0 && rest_of_line[len - 1] != '\n') {
      fprintf(output, "\n");
    }

    next_timestamps[station_id] += 10;

    if ((i + 1) % 100000 == 0) {
      printf("  Written %ld extended rows...\n", i + 1);
    }
  }

  fclose(input);
  fclose(output);

  long total_rows = original_rows + rows_to_add;
  printf("\nExtension complete!\n");
  printf("Total rows in output file: %ld (+ 1 header)\n", total_rows);
  printf("Output written to: %s\n", output_path);

  return 0;
}
