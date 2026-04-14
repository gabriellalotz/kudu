// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <getopt.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <streambuf>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <kudu/client/client.h>
#include <kudu/client/write_op.h>
#include <kudu/common/partial_row.h>
#include <kudu/util/slice.h>
#include <prometheus/counter.h>
#include <prometheus/exposer.h>
#include <prometheus/gauge.h>
#include <prometheus/gateway.h>
#include <prometheus/registry.h>

#include "column_spec.h"

using kudu::client::KuduClient;
using kudu::client::KuduClientBuilder;
using kudu::client::KuduColumnSchema;
using kudu::client::KuduError;
using kudu::client::KuduInsert;
using kudu::client::KuduSchema;
using kudu::client::KuduSchemaBuilder;
using kudu::client::KuduSession;
using kudu::client::KuduTable;
using kudu::client::KuduTableCreator;
using kudu::client::sp::shared_ptr;
using kudu::KuduPartialRow;
using kudu::Slice;
using kudu::Status;

using std::array;
using std::cerr;
using std::cout;
using std::errc;
using std::from_chars;
using std::ifstream;
using std::getenv;
using std::getline;
using std::ostream;
using std::string;
using std::string_view;
using std::unique_ptr;
using std::vector;

namespace {

const auto kTableName = "default.hits";
constexpr int kNumReplicas = 3;
constexpr size_t kExpectedFieldCount = ingest_schema::kColumns.size();
constexpr int64_t kProgressInterval = 10000;

constexpr int kDefaultMetricsPort = 8080;
const auto kDefaultMetricsPushJob = "kudu_ingest";
const auto kMasterEnvVar = "KUDU_MASTER";
const auto kMetricsEnvVar = "KUDU_INGEST_METRICS_PORT";
const auto kMetricsOutputEnvVar = "KUDU_INGEST_METRICS_OUTPUT";
const auto kMetricsKeepaliveEnvVar = "KUDU_INGEST_METRICS_KEEPALIVE_SECONDS";
const auto kMetricsPushGatewayEnvVar = "KUDU_INGEST_METRICS_PUSH_GATEWAY";
const auto kMetricsPushJobEnvVar = "KUDU_INGEST_METRICS_PUSH_JOB";
const auto kRunIdEnvVar = "KUDU_INGEST_RUN_ID";

enum class FlushMode {
  kBackground,
  kManual,
};

const char* FlushModeName(const FlushMode mode) {
  return mode == FlushMode::kManual ? "manual" : "background";
}

struct AppConfig {
  string file_path;
  string master_address;
  bool quiet = false;
  int metrics_port = kDefaultMetricsPort;
  string metrics_output_path;
  int metrics_keepalive_seconds = 0;
  bool metrics_keepalive_forever = false;
  string metrics_push_gateway;
  string metrics_push_job = kDefaultMetricsPushJob;
  string run_id = "default";
  FlushMode flush_mode = FlushMode::kBackground;
  // Only used with --flush-mode manual.
  int64_t flush_interval = 10000;
  int buffer_size_mb = 100;
  int num_threads = 1;
  bool dry_run = false;
};

AppConfig g_config;

class DiscardStreamBuffer final : public std::streambuf {
 protected:
  int overflow(const int ch) override {
    return traits_type::not_eof(ch);
  }
};

ostream& VerboseStream() {
  static DiscardStreamBuffer discard_buffer;
  static ostream discard_stream(&discard_buffer);
  return g_config.quiet ? discard_stream : cout;
}

struct IngestResult {
  int64_t rows_read = 0;
  int64_t rows_inserted = 0;
  int64_t error_count = 0;
  vector<double> flush_latencies_ms;
};

struct IngestMetrics {
  std::shared_ptr<prometheus::Registry> registry;
  unique_ptr<prometheus::Exposer> exposer;
  unique_ptr<prometheus::Gateway> gateway;
  prometheus::Counter* rows_read = nullptr;
  prometheus::Counter* rows_inserted = nullptr;
  prometheus::Counter* error_count = nullptr;
  prometheus::Gauge* elapsed_seconds = nullptr;
  prometheus::Gauge* rows_per_second = nullptr;
};

struct FileSegment {
  std::streamoff start_offset = 0;
  std::streamoff end_offset = 0;
  bool is_last = false;
};

// Removes leading and trailing ASCII whitespace before parsing TSV scalar values.
string_view TrimAsciiWhitespace(const string_view input) {
  const auto is_ascii_whitespace = [](const char ch) {
    return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r';
  };

  size_t begin_idx = 0;
  size_t end_idx = input.size();
  while (begin_idx < end_idx && is_ascii_whitespace(input[begin_idx])) {
    begin_idx++;
  }
  while (end_idx > begin_idx && is_ascii_whitespace(input[end_idx - 1])) {
    end_idx--;
  }
  return input.substr(begin_idx, end_idx - begin_idx);
}

template <typename IntType>
Status ParseIntegral(const string_view str, const char* type_name, IntType* out) {
  const string_view trimmed = TrimAsciiWhitespace(str);

  IntType parsed = 0;
  const auto begin = trimmed.data();
  const auto end = trimmed.data() + trimmed.size();
  const auto result = from_chars(begin, end, parsed);
  if (result.ec != errc() || result.ptr != end) {
    return Status::InvalidArgument("invalid " + string(type_name) + " value: " + string(str));
  }
  *out = parsed;
  return Status::OK();
}

string GetEnvOrDefault(const char* name, const string& default_value) {
  const char* raw_value = getenv(name);
  if (raw_value == nullptr || raw_value[0] == '\0') {
    return default_value;
  }
  return string(raw_value);
}

// A bad value is an error rather than a silent fallback to the default, so a
// typo doesn't quietly change what a benchmark run measures.
bool GetEnvOrDefaultInt(const char* name, const int default_value, int* out) {
  const char* raw_value = getenv(name);
  if (raw_value == nullptr || raw_value[0] == '\0') {
    *out = default_value;
    return true;
  }
  if (!ParseIntegral<int>(raw_value, "int", out).ok()) {
    cerr << "Invalid value for $" << name << ": " << raw_value << "\n";
    return false;
  }
  return true;
}

void ParseGatewayEndpoint(const string& endpoint, string* host, string* port) {
  string_view value = endpoint;
  for (const string_view prefix : {"http://", "https://"}) {
    if (value.substr(0, prefix.size()) == prefix) {
      value.remove_prefix(prefix.size());
      break;
    }
  }

  *host = string(value);
  *port = "9091";
  const size_t colon = value.rfind(':');
  if (colon != string_view::npos && colon > 0 && colon + 1 < value.size()) {
    *host = string(value.substr(0, colon));
    *port = string(value.substr(colon + 1));
  }
}

void PrintUsage(const char* binary) {
  cerr << "Usage: " << binary << " <tsv_file_path> [options]\n"
       << "  tsv_file_path                 Path to the TSV file to ingest\n"
       << "  --master <host:port>          Kudu master address (default: localhost:7051"
       << " or $KUDU_MASTER)\n"
       << "  --quiet                       Suppress non-essential progress/info logging\n"
       << "  --flush-mode <mode>           background (AUTO_FLUSH_BACKGROUND, default)"
       << " or manual (MANUAL_FLUSH)\n"
       << "  --flush-interval <rows>       Rows between flushes in manual mode"
       << " (default: 10000)\n"
       << "  --buffer-size-mb <mb>         Mutation buffer size per session"
       << " (default: 100)\n"
       << "  --num-threads <n>             Parallel writer threads, each with its own"
       << " session (default: 1)\n"
       << "  --dry-run                     Parse the TSV without writing to Kudu\n"
       << "  --run-id <id>                 Label to identify a benchmark run"
       << " (default: $KUDU_INGEST_RUN_ID or default)\n"
       << "  --metrics-port <port>         Port for the /metrics endpoint, 0 disables it"
       << " (default: " << kDefaultMetricsPort << " or $KUDU_INGEST_METRICS_PORT)\n"
       << "  --metrics-output <path>       Write a JSON summary to a file"
       << " (default: $KUDU_INGEST_METRICS_OUTPUT)\n"
       << "  --metrics-push-gateway <host:port>\n"
       << "                                Pushgateway address"
       << " (default: $KUDU_INGEST_METRICS_PUSH_GATEWAY)\n"
       << "  --metrics-push-job <name>     Pushgateway job name (default: "
       << kDefaultMetricsPushJob << " or $KUDU_INGEST_METRICS_PUSH_JOB)\n"
       << "  --metrics-keepalive-seconds <n>\n"
       << "                                Keep the metrics endpoint up after ingest"
       << " (default: $KUDU_INGEST_METRICS_KEEPALIVE_SECONDS)\n"
       << "  --metrics-keepalive           Keep the metrics endpoint up indefinitely\n"
       << "  --help                        Show this help\n";
}

bool ParseArgs(const int argc,
               char* argv[],
               AppConfig* config,
               bool* help_requested) {
  *help_requested = false;

  config->master_address = GetEnvOrDefault(kMasterEnvVar, "localhost:7051");
  config->metrics_output_path = GetEnvOrDefault(kMetricsOutputEnvVar, "");
  config->metrics_push_gateway = GetEnvOrDefault(kMetricsPushGatewayEnvVar, "");
  config->metrics_push_job = GetEnvOrDefault(kMetricsPushJobEnvVar, kDefaultMetricsPushJob);
  config->run_id = GetEnvOrDefault(kRunIdEnvVar, "default");
  if (!GetEnvOrDefaultInt(kMetricsEnvVar, kDefaultMetricsPort, &config->metrics_port) ||
      !GetEnvOrDefaultInt(kMetricsKeepaliveEnvVar, 0, &config->metrics_keepalive_seconds)) {
    return false;
  }

  enum LongOnlyOption {
    kMaster = 256,
    kMetricsPort,
    kMetricsOutput,
    kMetricsKeepalive,
    kMetricsKeepaliveSeconds,
    kMetricsPushGateway,
    kMetricsPushJob,
    kRunId,
    kFlushMode,
    kFlushInterval,
    kBufferSizeMb,
    kNumThreads,
    kDryRun,
  };

  optind = 1;
  opterr = 0;
  static constexpr option kLongOptions[] = {
      {"help", no_argument, nullptr, 'h'},
      {"quiet", no_argument, nullptr, 'q'},
      {"master", required_argument, nullptr, kMaster},
      {"metrics-port", required_argument, nullptr, kMetricsPort},
      {"metrics-output", required_argument, nullptr, kMetricsOutput},
      {"metrics-keepalive", no_argument, nullptr, kMetricsKeepalive},
      {"metrics-keepalive-forever", no_argument, nullptr, kMetricsKeepalive},
      {"metrics-keepalive-seconds", required_argument, nullptr, kMetricsKeepaliveSeconds},
      {"metrics-push-gateway", required_argument, nullptr, kMetricsPushGateway},
      {"metrics-push-job", required_argument, nullptr, kMetricsPushJob},
      {"run-id", required_argument, nullptr, kRunId},
      {"flush-mode", required_argument, nullptr, kFlushMode},
      {"flush-interval", required_argument, nullptr, kFlushInterval},
      {"buffer-size-mb", required_argument, nullptr, kBufferSizeMb},
      {"num-threads", required_argument, nullptr, kNumThreads},
      {"dry-run", no_argument, nullptr, kDryRun},
      {nullptr, 0, nullptr, 0},
  };

  const auto parse_int = [](const char* name, int* out) {
    if (!ParseIntegral<int>(optarg, "int", out).ok()) {
      cerr << "Invalid value for --" << name << ": " << optarg << "\n";
      return false;
    }
    return true;
  };

  int option_index = 0;
  int opt = 0;
  while ((opt = getopt_long(argc, argv, "hq", kLongOptions, &option_index)) != -1) {
    switch (opt) {
      case 'h':
        *help_requested = true;
        return true;
      case 'q':
        config->quiet = true;
        break;
      case kMaster:
        config->master_address = optarg;
        break;
      case kMetricsPort:
        if (!parse_int("metrics-port", &config->metrics_port)) return false;
        break;
      case kMetricsOutput:
        config->metrics_output_path = optarg;
        break;
      case kMetricsKeepalive:
        config->metrics_keepalive_forever = true;
        break;
      case kMetricsKeepaliveSeconds:
        if (!parse_int("metrics-keepalive-seconds", &config->metrics_keepalive_seconds)) {
          return false;
        }
        break;
      case kMetricsPushGateway:
        config->metrics_push_gateway = optarg;
        break;
      case kMetricsPushJob:
        config->metrics_push_job = optarg;
        break;
      case kRunId:
        config->run_id = optarg;
        break;
      case kFlushMode:
        if (string_view(optarg) == "background") {
          config->flush_mode = FlushMode::kBackground;
        } else if (string_view(optarg) == "manual") {
          config->flush_mode = FlushMode::kManual;
        } else {
          cerr << "Invalid value for --flush-mode: " << optarg
               << " (expected background or manual)\n";
          return false;
        }
        break;
      case kFlushInterval:
        if (!ParseIntegral<int64_t>(optarg, "int64", &config->flush_interval).ok()) {
          cerr << "Invalid value for --flush-interval: " << optarg << "\n";
          return false;
        }
        break;
      case kBufferSizeMb:
        if (!parse_int("buffer-size-mb", &config->buffer_size_mb)) return false;
        break;
      case kNumThreads:
        if (!parse_int("num-threads", &config->num_threads)) return false;
        break;
      case kDryRun:
        config->dry_run = true;
        break;
      default:
        cerr << "Unknown option or missing value: " << argv[optind - 1] << "\n";
        return false;
    }
  }

  if (optind >= argc) {
    return false;
  }
  config->file_path = argv[optind++];

  if (optind != argc) {
    cerr << "Unexpected argument: " << argv[optind] << "\n";
    return false;
  }

  if (config->flush_interval < 0) {
    cerr << "--flush-interval must be >= 0\n";
    return false;
  }
  if (config->buffer_size_mb < 1) {
    cerr << "--buffer-size-mb must be >= 1\n";
    return false;
  }
  if (config->num_threads < 1) {
    cerr << "--num-threads must be >= 1\n";
    return false;
  }
  return true;
}

// Split a line by tab character into a reusable fixed-size field buffer.
size_t SplitByTab(const string& line, array<string_view, kExpectedFieldCount>* fields) {
  size_t count = 0;
  size_t start = 0;
  while (start <= line.size()) {
    const size_t tab = line.find('\t', start);
    const size_t token_len = (tab == string::npos) ? (line.size() - start) : (tab - start);
    if (count >= kExpectedFieldCount) {
      return kExpectedFieldCount + 1;
    }
    (*fields)[count] = string_view(line.data() + start, token_len);
    ++count;
    if (tab == string::npos) {
      break;
    }
    start = tab + 1;
  }
  return count;
}

KuduColumnSchema::DataType ToKuduType(const ingest_schema::FieldType field_type) {
  switch (field_type) {
    case ingest_schema::FieldType::kInt16:
      return KuduColumnSchema::INT16;
    case ingest_schema::FieldType::kInt32:
      return KuduColumnSchema::INT32;
    case ingest_schema::FieldType::kInt64:
      return KuduColumnSchema::INT64;
    case ingest_schema::FieldType::kString:
      return KuduColumnSchema::STRING;
    case ingest_schema::FieldType::kUnixTimeMicros:
      return KuduColumnSchema::UNIXTIME_MICROS;
    default:
      return KuduColumnSchema::STRING;
  }
}

// Returns true when a descriptor column name belongs to the configured primary key.
bool IsPrimaryKeyColumnName(const string_view column_name) {
  for (const auto* primary_name : ingest_schema::kPrimaryKeyColumns) {
    if (column_name == primary_name) {
      return true;
    }
  }
  return false;
}

// Maps TSV field positions to Kudu schema column indexes so rows can be populated by index.
Status BuildColumnIndexMap(const KuduSchema& schema,
                           array<int, kExpectedFieldCount>* column_index_map) {
  for (size_t tsv_idx = 0; tsv_idx < kExpectedFieldCount; ++tsv_idx) {
    (*column_index_map)[tsv_idx] = -1;
  }

  for (size_t schema_idx = 0; schema_idx < schema.num_columns(); ++schema_idx) {
    const auto schema_col = schema.Column(schema_idx);
    for (size_t tsv_idx = 0; tsv_idx < kExpectedFieldCount; ++tsv_idx) {
      if (schema_col.name() == ingest_schema::kColumns[tsv_idx].name) {
        (*column_index_map)[tsv_idx] = static_cast<int>(schema_idx);
        break;
      }
    }
  }

  for (size_t tsv_idx = 0; tsv_idx < kExpectedFieldCount; ++tsv_idx) {
    if ((*column_index_map)[tsv_idx] < 0) {
      return Status::InvalidArgument(
          "missing column in table schema: " + string(ingest_schema::kColumns[tsv_idx].name));
    }
  }

  return Status::OK();
}

Status PopulateRow(const array<string_view, kExpectedFieldCount>& fields,
                   const array<int, kExpectedFieldCount>& column_index_map,
                   KuduPartialRow* row) {
  int64_t i64 = 0;
  int32_t i32 = 0;
  int16_t i16 = 0;

  for (size_t idx = 0; idx < kExpectedFieldCount; ++idx) {
    const auto& column = ingest_schema::kColumns[idx];
    const int col_idx = column_index_map[idx];
    switch (column.field_type) {
      case ingest_schema::FieldType::kInt16:
        KUDU_RETURN_NOT_OK(ParseIntegral<int16_t>(fields[idx], "int16", &i16));
        KUDU_RETURN_NOT_OK(row->SetInt16(col_idx, i16));
        break;
      case ingest_schema::FieldType::kInt32:
        KUDU_RETURN_NOT_OK(ParseIntegral<int32_t>(fields[idx], "int32", &i32));
        KUDU_RETURN_NOT_OK(row->SetInt32(col_idx, i32));
        break;
      case ingest_schema::FieldType::kInt64:
        KUDU_RETURN_NOT_OK(ParseIntegral<int64_t>(fields[idx], "int64", &i64));
        KUDU_RETURN_NOT_OK(row->SetInt64(col_idx, i64));
        break;
      case ingest_schema::FieldType::kString:
        KUDU_RETURN_NOT_OK(row->SetString(col_idx,
                                          Slice(fields[idx].data(), fields[idx].size())));
        break;
      case ingest_schema::FieldType::kUnixTimeMicros:
        KUDU_RETURN_NOT_OK(ParseIntegral<int64_t>(fields[idx], "int64", &i64));
        KUDU_RETURN_NOT_OK(row->SetUnixTimeMicros(col_idx, i64));
        break;
    }
  }

  return Status::OK();
}

// Create the table schema matching FastData schema
Status CreateSchema(KuduSchema* schema) {
  KuduSchemaBuilder schema_builder;
  vector<string> primary_key_columns;
  primary_key_columns.reserve(ingest_schema::kPrimaryKeyColumns.size());

  for (const auto* primary_name : ingest_schema::kPrimaryKeyColumns) {
    const ingest_schema::ColumnSpec* spec =
        ingest_schema::FindColumnSpecByName(primary_name);
    if (spec == nullptr) {
      return Status::InvalidArgument(
          "primary key column missing from descriptor table: " + string(primary_name));
    }
    primary_key_columns.emplace_back(primary_name);
    schema_builder.AddColumn(spec->name)->Type(ToKuduType(spec->field_type))->NotNull();
  }

  schema_builder.SetPrimaryKey(primary_key_columns);

  for (const auto& spec : ingest_schema::kColumns) {
    if (IsPrimaryKeyColumnName(spec.name)) {
      continue;
    }
    schema_builder.AddColumn(spec.name)->Type(ToKuduType(spec.field_type))->NotNull();
  }

  return schema_builder.Build(schema);
}

// Create the Kudu table
Status CreateTable(const shared_ptr<KuduClient>& client) {
  ostream& out = VerboseStream();

  // Check if table already exists
  bool table_exists = false;
  KUDU_RETURN_NOT_OK(client->TableExists(kTableName, &table_exists));

  if (table_exists) {
    out << "Table '" << kTableName << "' already exists\n";
    return Status::OK();
  }

  out << "Creating table '" << kTableName << "'...\n";

  // Create schema
  KuduSchema schema;
  KUDU_RETURN_NOT_OK(CreateSchema(&schema));

  // Create table with hash partitioning
  const unique_ptr<KuduTableCreator> table_creator(client->NewTableCreator());

  KUDU_RETURN_NOT_OK(table_creator->table_name(kTableName)
    .schema(&schema)
    .add_hash_partitions({"CounterID", "EventDate", "UserID"}, 8)  // 8 hash buckets
    .set_range_partition_columns({"EventDate"})
    .num_replicas(kNumReplicas)
    .Create());

  out << "Table '" << kTableName << "' created successfully\n";
  return Status::OK();
}

Status StartMetrics(const AppConfig& config, unique_ptr<IngestMetrics>* out) {
  out->reset();
  if (config.metrics_port <= 0 && config.metrics_push_gateway.empty()) {
    return Status::OK();
  }

  auto metrics = std::make_unique<IngestMetrics>();
  metrics->registry = std::make_shared<prometheus::Registry>();
  // prometheus-cpp throws if the port is already taken. Report it like any
  // other startup error instead of crashing.
  try {
    if (config.metrics_port > 0) {
      metrics->exposer = std::make_unique<prometheus::Exposer>(
          "0.0.0.0:" + std::to_string(config.metrics_port));
      metrics->exposer->RegisterCollectable(metrics->registry);
    }
    if (!config.metrics_push_gateway.empty()) {
      string gateway_host;
      string gateway_port;
      ParseGatewayEndpoint(config.metrics_push_gateway, &gateway_host, &gateway_port);
      metrics->gateway = std::make_unique<prometheus::Gateway>(
          gateway_host, gateway_port, config.metrics_push_job,
          prometheus::Labels{}, "", "", std::chrono::seconds(10));
      metrics->gateway->RegisterCollectable(metrics->registry);
    }
  } catch (const std::exception& e) {
    return Status::RuntimeError("failed to start metrics", e.what());
  }

  const prometheus::Labels labels = {
      {"run_id", config.run_id},
      {"threads", std::to_string(config.num_threads)},
      {"flush_mode", FlushModeName(config.flush_mode)},
      {"flush_interval", std::to_string(config.flush_interval)},
      {"buffer_size_mb", std::to_string(config.buffer_size_mb)},
      {"dry_run", config.dry_run ? "true" : "false"},
  };

  metrics->rows_read = &prometheus::BuildCounter()
                            .Name("kudu_ingest_rows_read")
                            .Help("Rows read from TSV")
                            .Register(*metrics->registry)
                            .Add(labels);
  metrics->rows_inserted = &prometheus::BuildCounter()
                                .Name("kudu_ingest_rows_inserted")
                                .Help("Rows successfully inserted")
                                .Register(*metrics->registry)
                                .Add(labels);
  metrics->error_count = &prometheus::BuildCounter()
                              .Name("kudu_ingest_error_count")
                              .Help("Total error count")
                              .Register(*metrics->registry)
                              .Add(labels);
  metrics->elapsed_seconds = &prometheus::BuildGauge()
                                  .Name("kudu_ingest_elapsed_seconds")
                                  .Help("Elapsed seconds for ingest")
                                  .Register(*metrics->registry)
                                  .Add(labels);
  metrics->rows_per_second = &prometheus::BuildGauge()
                                  .Name("kudu_ingest_rows_per_second")
                                  .Help("Rows per second")
                                  .Register(*metrics->registry)
                                  .Add(labels);

  *out = std::move(metrics);
  return Status::OK();
}

string BuildJsonSummary(const IngestResult& result,
                        const double elapsed_seconds,
                        const double rows_per_second,
                        const bool include_rows_read) {
  std::ostringstream out;
  out << std::setprecision(6);
  out << "{";
  if (include_rows_read) {
    out << "\"rows_read\":" << result.rows_read << ",";
  }
  out << "\"rows_inserted\":" << result.rows_inserted << ","
      << "\"elapsed_seconds\":" << elapsed_seconds << ","
      << "\"rows_per_second\":" << rows_per_second << ","
      << "\"error_count\":" << result.error_count
      << ",\"flush_latencies_ms\":[";
  for (size_t i = 0; i < result.flush_latencies_ms.size(); ++i) {
    if (i > 0) {
      out << ",";
    }
    out << result.flush_latencies_ms[i];
  }
  out << "]}";
  return out.str();
}

void WriteMetricsSummary(const string& path,
                         const IngestResult& result,
                         const double elapsed_seconds,
                         const double rows_per_second) {
  if (path.empty()) {
    return;
  }
  std::ofstream out(path);
  if (!out.is_open()) {
    cerr << "Failed to write metrics summary to " << path << "\n";
    return;
  }
  out << BuildJsonSummary(result, elapsed_seconds, rows_per_second, true) << "\n";
}

void PushMetrics(IngestMetrics* metrics, const AppConfig& config) {
  if (!metrics || !metrics->gateway) {
    return;
  }
  const int status_code = metrics->gateway->Push();
  if (status_code < 100 || status_code >= 400) {
    cerr << "Failed to push metrics to " << config.metrics_push_gateway
         << " (status=" << status_code << ")\n";
  }
}

void KeepMetricsAlive(const AppConfig& config) {
  if (config.metrics_keepalive_forever) {
    VerboseStream() << "Keeping metrics endpoint alive indefinitely...\n" << std::flush;
    while (true) {
      std::this_thread::sleep_for(std::chrono::seconds(60));
    }
  }
  if (config.metrics_keepalive_seconds > 0) {
    VerboseStream() << "Keeping metrics endpoint alive for "
                    << config.metrics_keepalive_seconds << " seconds...\n" << std::flush;
    std::this_thread::sleep_for(std::chrono::seconds(config.metrics_keepalive_seconds));
  }
}

// Splits the file into byte ranges, one per thread. The reader aligns each
// range to line boundaries.
Status BuildFileSegments(const string& file_path,
                         const int num_threads,
                         vector<FileSegment>* segments) {
  ifstream infile(file_path, std::ios::binary | std::ios::ate);
  if (!infile.is_open()) {
    return Status::IOError("Failed to open file: " + file_path);
  }
  const std::streamoff file_size = infile.tellg();
  if (file_size < 0) {
    return Status::IOError("Failed to stat file: " + file_path);
  }

  int thread_count = std::max(1, num_threads);
  if (file_size / thread_count == 0) {
    thread_count = 1;
  }
  const std::streamoff segment_size = file_size / thread_count;
  segments->clear();
  segments->reserve(thread_count);

  std::streamoff start = 0;
  for (int i = 0; i < thread_count; ++i) {
    const bool is_last = i == thread_count - 1;
    const std::streamoff end = is_last ? file_size : start + segment_size;
    segments->push_back({start, end, is_last});
    start = end;
  }
  return Status::OK();
}

Status TimedFlush(KuduSession* session, vector<double>* latencies_ms) {
  const auto start_time = std::chrono::steady_clock::now();
  KUDU_RETURN_NOT_OK(session->Flush());
  const std::chrono::duration<double, std::milli> elapsed =
      std::chrono::steady_clock::now() - start_time;
  latencies_ms->push_back(elapsed.count());
  return Status::OK();
}

// Reads the lines that start inside 'segment' and writes them through a
// session of its own. In dry-run mode rows are still parsed into a
// KuduPartialRow so the parsing cost stays comparable to a real run.
Status InsertSegmentFromFile(const shared_ptr<KuduClient>& client,
                             const AppConfig& config,
                             const FileSegment& segment,
                             const string& log_prefix,
                             IngestMetrics* metrics,
                             IngestResult* result) {
  ostream& out = VerboseStream();
  ifstream infile(config.file_path, std::ios::binary);
  if (!infile.is_open()) {
    return Status::IOError("Failed to open file: " + config.file_path);
  }

  // A line that straddles the segment start belongs to the previous segment.
  if (segment.start_offset > 0) {
    infile.seekg(segment.start_offset - 1);
    char previous = '\0';
    infile.get(previous);
    if (previous != '\n') {
      string discard;
      getline(infile, discard);
    }
  }

  shared_ptr<KuduTable> table;
  shared_ptr<KuduSession> session;
  KuduSchema dry_run_schema;
  unique_ptr<KuduPartialRow> dry_run_row;
  array<int, kExpectedFieldCount> column_index_map;
  if (config.dry_run) {
    KUDU_RETURN_NOT_OK(CreateSchema(&dry_run_schema));
    KUDU_RETURN_NOT_OK(BuildColumnIndexMap(dry_run_schema, &column_index_map));
    dry_run_row.reset(dry_run_schema.NewRow());
  } else {
    KUDU_RETURN_NOT_OK(client->OpenTable(kTableName, &table));
    KUDU_RETURN_NOT_OK(BuildColumnIndexMap(table->schema(), &column_index_map));
    session = client->NewSession();
    KUDU_RETURN_NOT_OK(session->SetFlushMode(config.flush_mode == FlushMode::kManual
                                                 ? KuduSession::MANUAL_FLUSH
                                                 : KuduSession::AUTO_FLUSH_BACKGROUND));
    KUDU_RETURN_NOT_OK(session->SetMutationBufferSpace(
        static_cast<size_t>(config.buffer_size_mb) * 1024 * 1024));
    session->SetTimeoutMillis(60000);
  }

  const bool manual_flush = !config.dry_run && config.flush_mode == FlushMode::kManual;
  string line;
  int64_t rows_read = 0;
  int64_t rows_inserted = 0;
  int64_t error_count = 0;
  int64_t rows_since_flush = 0;
  array<string_view, kExpectedFieldCount> fields;

  // Prometheus counters are updated in batches. They're shared by all
  // threads, and updating them per row costs more than the work we measure.
  int64_t reported_read = 0;
  int64_t reported_inserted = 0;
  int64_t reported_errors = 0;
  const auto report_metrics = [&]() {
    if (metrics == nullptr) {
      return;
    }
    // A counter can't go down; Increment() ignores negative values.
    metrics->rows_read->Increment(static_cast<double>(rows_read - reported_read));
    metrics->rows_inserted->Increment(static_cast<double>(rows_inserted - reported_inserted));
    metrics->error_count->Increment(static_cast<double>(error_count - reported_errors));
    reported_read = rows_read;
    reported_inserted = rows_inserted;
    reported_errors = error_count;
  };

  while (getline(infile, line)) {
    if (!line.empty()) {
      rows_read++;
      if (rows_read % kProgressInterval == 0) {
        report_metrics();
        if (config.num_threads == 1) {
          out << "Processed " << rows_read << " rows...\n";
        }
      }

      const size_t field_count = SplitByTab(line, &fields);
      if (field_count != kExpectedFieldCount) {
        cerr << log_prefix << "Warning: Line " << rows_read
             << " has " << field_count << " fields, expected "
             << kExpectedFieldCount << ". Skipping.\n";
        error_count++;
      } else {
        unique_ptr<KuduInsert> insert;
        KuduPartialRow* row = dry_run_row.get();
        if (!config.dry_run) {
          insert.reset(table->NewInsert());
          row = insert->mutable_row();
        }
        const Status row_status = PopulateRow(fields, column_index_map, row);
        if (!row_status.ok()) {
          cerr << log_prefix << "Error parsing row " << rows_read << ": "
               << row_status.ToString() << "\n";
          error_count++;
        } else if (!config.dry_run) {
          const Status s = session->Apply(insert.release());
          if (!s.ok()) {
            cerr << log_prefix << "Error applying insert for row " << rows_read << ": "
                 << s.ToString() << "\n";
            error_count++;
          } else {
            rows_inserted++;
            rows_since_flush++;
            if (manual_flush && config.flush_interval > 0 &&
                rows_since_flush >= config.flush_interval) {
              KUDU_RETURN_NOT_OK(TimedFlush(session.get(), &result->flush_latencies_ms));
              rows_since_flush = 0;
            }
          }
        }
      }
    }

    if (!segment.is_last) {
      const std::streamoff position = infile.tellg();
      if (position != -1 && position >= segment.end_offset) {
        break;
      }
    }
  }

  if (!config.dry_run) {
    // Wait for everything to be acknowledged before checking errors.
    if (manual_flush && rows_since_flush > 0) {
      KUDU_RETURN_NOT_OK(TimedFlush(session.get(), &result->flush_latencies_ms));
    } else {
      KUDU_RETURN_NOT_OK(session->Flush());
    }

    if (session->CountPendingErrors() > 0) {
      vector<KuduError*> errors;
      bool overflow = false;
      session->GetPendingErrors(&errors, &overflow);
      const auto failed = static_cast<int64_t>(errors.size());
      // These rows were applied, so they were counted as inserted above.
      error_count += failed;
      rows_inserted -= failed;

      cerr << "\n" << log_prefix << "Errors occurred during insertion:\n";
      int displayed_errors = 0;
      for (const auto* error : errors) {
        if (displayed_errors < 10) {  // Only show first 10 errors
          cerr << "  - " << error->status().ToString() << "\n";
          displayed_errors++;
        }
        delete error;
      }
      if (errors.size() > 10) {
        cerr << "  ... and " << (errors.size() - 10) << " more errors\n";
      }
      if (overflow) {
        cerr << "  - Error buffer overflowed; some errors were discarded\n";
      }
    }
  }

  report_metrics();
  result->rows_read = rows_read;
  result->rows_inserted = rows_inserted;
  result->error_count = error_count;
  return Status::OK();
}

// Insert data from TSV file into the table
Status InsertDataFromFile(const shared_ptr<KuduClient>& client,
                          const AppConfig& config,
                          IngestMetrics* metrics,
                          IngestResult* result) {
  ostream& out = VerboseStream();
  out << "\nReading data from file: " << config.file_path << '\n';

  vector<FileSegment> segments;
  KUDU_RETURN_NOT_OK(BuildFileSegments(config.file_path, config.num_threads, &segments));

  out << "Inserting data" << (config.dry_run ? " (dry run)" : "")
      << " using " << segments.size() << " thread(s)...\n";

  vector<IngestResult> thread_results(segments.size());
  vector<Status> thread_status(segments.size());
  const auto run_segment = [&](const size_t i) {
    const string log_prefix =
        segments.size() > 1 ? "[thread " + std::to_string(i) + "] " : "";
    thread_status[i] = InsertSegmentFromFile(client, config, segments[i], log_prefix,
                                             metrics, &thread_results[i]);
  };

  if (segments.size() == 1) {
    run_segment(0);
  } else {
    vector<std::thread> threads;
    threads.reserve(segments.size());
    for (size_t i = 0; i < segments.size(); ++i) {
      threads.emplace_back(run_segment, i);
    }
    for (auto& thread : threads) {
      thread.join();
    }
  }

  for (const auto& status : thread_status) {
    KUDU_RETURN_NOT_OK(status);
  }

  IngestResult aggregate;
  for (const auto& thread_result : thread_results) {
    aggregate.rows_read += thread_result.rows_read;
    aggregate.rows_inserted += thread_result.rows_inserted;
    aggregate.error_count += thread_result.error_count;
    aggregate.flush_latencies_ms.insert(aggregate.flush_latencies_ms.end(),
                                        thread_result.flush_latencies_ms.begin(),
                                        thread_result.flush_latencies_ms.end());
  }

  const int64_t rows_ok = config.dry_run
      ? aggregate.rows_read - aggregate.error_count
      : aggregate.rows_inserted;
  const char* verb = config.dry_run ? "parsed" : "inserted";
  if (aggregate.error_count == 0) {
    out << "\n[OK] Successfully " << verb << " " << rows_ok << " rows\n";
  } else {
    cout << "\n[WARN] " << rows_ok << " rows " << verb << ", "
         << aggregate.error_count << " error(s)\n";
  }
  *result = std::move(aggregate);
  return Status::OK();
}

}  // namespace

int main(const int argc, char* argv[]) {
  bool help_requested = false;
  if (!ParseArgs(argc, argv, &g_config, &help_requested)) {
    PrintUsage(argv[0]);
    return 1;
  }
  if (help_requested) {
    PrintUsage(argv[0]);
    return 0;
  }

  ostream& out = VerboseStream();
  out << string(80, '=') << '\n';
  out << "Kudu C++ Client - Data Insertion from TSV\n";
  out << string(80, '=') << "\n\n";
  out << "TSV File: " << g_config.file_path << '\n';
  out << "Run ID: " << g_config.run_id << '\n';
  out << "Threads: " << g_config.num_threads
      << ", flush mode: " << FlushModeName(g_config.flush_mode);
  if (g_config.flush_mode == FlushMode::kManual) {
    out << " (every " << g_config.flush_interval << " rows)";
  }
  out << ", buffer: " << g_config.buffer_size_mb << " MB\n";

  unique_ptr<IngestMetrics> metrics;
  Status s = StartMetrics(g_config, &metrics);
  if (!s.ok()) {
    cerr << "Error starting metrics: " << s.ToString() << "\n";
    return 1;
  }
  if (g_config.metrics_port > 0) {
    out << "Metrics endpoint: http://localhost:" << g_config.metrics_port << "/metrics\n";
  }
  if (!g_config.metrics_push_gateway.empty()) {
    out << "Metrics push gateway: " << g_config.metrics_push_gateway
        << " (job=" << g_config.metrics_push_job << ")\n";
  }

  shared_ptr<KuduClient> client;
  if (g_config.dry_run) {
    out << "Dry run: parsing TSV without writing to Kudu\n";
  } else {
    out << "Connecting to Kudu master at: " << g_config.master_address << '\n';
    s = KuduClientBuilder()
      .add_master_server_addr(g_config.master_address)
      .Build(&client);
    if (!s.ok()) {
      cerr << "Error creating Kudu client: " << s.ToString() << "\n";
      return 1;
    }
    out << "[OK] Connected to Kudu master\n\n";

    s = CreateTable(client);
    if (!s.ok()) {
      cerr << "Error creating table: " << s.ToString() << "\n";
      return 1;
    }
  }

  const auto start_time = std::chrono::steady_clock::now();

  IngestResult ingest_result;
  s = InsertDataFromFile(client, g_config, metrics.get(), &ingest_result);
  if (!s.ok()) {
    cerr << "Error inserting data: " << s.ToString() << "\n";
    return 1;
  }

  const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start_time;
  const double seconds = elapsed.count();
  const int64_t rows_done = g_config.dry_run ? ingest_result.rows_read
                                             : ingest_result.rows_inserted;
  const double rows_per_second =
      seconds > 0.0 ? static_cast<double>(rows_done) / seconds : 0.0;
  if (metrics) {
    metrics->elapsed_seconds->Set(seconds);
    metrics->rows_per_second->Set(rows_per_second);
  }
  WriteMetricsSummary(g_config.metrics_output_path, ingest_result, seconds, rows_per_second);
  PushMetrics(metrics.get(), g_config);

  out << '\n';
  out << string(80, '=') << '\n';
  if (ingest_result.error_count == 0) {
    out << "[OK] Data ingestion completed successfully!\n";
  } else {
    cout << "[ERROR] Data ingestion completed with " << ingest_result.error_count
         << " error(s)\n";
  }
  out << "Time taken: " << seconds << " seconds\n";
  out << string(80, '=') << "\n\n";

  // Printed even with --quiet: the Makefile reads the last JSON line.
  cout << BuildJsonSummary(ingest_result, seconds, rows_per_second, false) << std::endl;

  KeepMetricsAlive(g_config);

  return ingest_result.error_count == 0 ? 0 : 1;
}
