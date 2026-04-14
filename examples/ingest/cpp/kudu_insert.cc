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

#include <array>
#include <charconv>
#include <chrono>
#include <fstream>
#include <iostream>
#include <memory>
#include <streambuf>
#include <string>
#include <string_view>
#include <vector>

#include <kudu/client/client.h>
#include <kudu/client/write_op.h>
#include <kudu/common/partial_row.h>
#include <kudu/util/slice.h>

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
const auto kMasterEnvVar = "KUDU_MASTER";
constexpr size_t kExpectedFieldCount = ingest_schema::kColumns.size();

struct AppConfig {
  string file_path;
  string master_address;
  bool quiet = false;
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
};

string GetEnvOrDefault(const char* name, const string& default_value) {
  const char* raw_value = getenv(name);
  if (raw_value == nullptr || raw_value[0] == '\0') {
    return default_value;
  }
  return string(raw_value);
}

void PrintUsage(const char* binary) {
  cerr << "Usage: " << binary << " <tsv_file_path>"
       << " [--master <host:port>] [--quiet]" << "\n";
  cerr << "  tsv_file_path   - Path to the TSV file to ingest" << "\n";
  cerr << "  --master        - Kudu master address (default: localhost:7051"
       << " or $KUDU_MASTER)" << "\n";
  cerr << "  --quiet         - Suppress non-essential progress/info logging" << "\n";
}

bool ParseArgs(const int argc,
               char* argv[],
               AppConfig* config,
               bool* help_requested) {
  *help_requested = false;

  config->master_address = GetEnvOrDefault(kMasterEnvVar, "localhost:7051");

  optind = 1;
  opterr = 0;
  static constexpr option kLongOptions[] = {
      {"help", no_argument, nullptr, 'h'},
      {"master", required_argument, nullptr, 'm'},
      {"quiet", no_argument, nullptr, 'q'},
      {nullptr, 0, nullptr, 0},
  };

  int option_index = 0;
  int opt = 0;
  while ((opt = getopt_long(argc, argv, "hmq", kLongOptions, &option_index)) != -1) {
    switch (opt) {
      case 'h':
        *help_requested = true;
        return true;
      case 'm':
        config->master_address = optarg;
        break;
      case 'q':
        config->quiet = true;
        break;
      default:
        return false;
    }
  }

  if (optind >= argc) {
    return false;
  }
  config->file_path = argv[optind++];

  if (optind != argc) {
    return false;
  }

  return true;
}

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

// Insert data from TSV file into the table
Status InsertDataFromFile(const shared_ptr<KuduClient>& client,
                          const string& file_path,
                          IngestResult& result) {
  ostream& out = VerboseStream();
  out << "\nReading data from file: " << file_path << '\n';

  // Open the file
  ifstream infile(file_path);
  if (!infile.is_open()) {
    return Status::IOError("Failed to open file: " + file_path);
  }

  // Open the table
  shared_ptr<KuduTable> table;
  KUDU_RETURN_NOT_OK(client->OpenTable(kTableName, &table));
  array<int, kExpectedFieldCount> column_index_map;
  KUDU_RETURN_NOT_OK(BuildColumnIndexMap(table->schema(), &column_index_map));

  // Create a session
  shared_ptr<KuduSession> session = client->NewSession();

  // Use background flushing to avoid explicit flush-pressure management.
  KUDU_RETURN_NOT_OK(session->SetFlushMode(KuduSession::AUTO_FLUSH_BACKGROUND));

  // Set mutation buffer size
  KUDU_RETURN_NOT_OK(session->SetMutationBufferSpace(100 * 1024 * 1024));  // 100MB

  // Set timeout
  session->SetTimeoutMillis(60000);  // 60 seconds

  string line;
  int64_t rows_read = 0;
  int64_t rows_inserted = 0;
  int64_t error_count = 0;
  constexpr int64_t kProgressInterval = 10000;
  array<string_view, kExpectedFieldCount> fields;

  out << "Inserting data...\n";

  while (getline(infile, line)) {
    if (line.empty()) continue;
    rows_read++;

    const size_t field_count = SplitByTab(line, &fields);

    // Expected column count from descriptor table.
    if (field_count != kExpectedFieldCount) {
      cerr << "Warning: Line " << rows_read
           << " has " << field_count << " fields, expected "
           << kExpectedFieldCount << ". Skipping."
           << "\n";
      error_count++;
      continue;
    }

    unique_ptr<KuduInsert> insert(table->NewInsert());
    KuduPartialRow* row = insert->mutable_row();
    Status row_status = PopulateRow(fields, column_index_map, row);
    if (!row_status.ok()) {
      cerr << "Error parsing row " << rows_read << ": "
           << row_status.ToString() << "\n";
      error_count++;
      continue;
    }

    Status s = session->Apply(insert.release());
    if (!s.ok()) {
      cerr << "Error applying insert for row " << rows_read << ": "
           << s.ToString() << "\n";
      error_count++;
      continue;
    }

    rows_inserted++;

    // Progress logging without forcing synchronous flushes.
    if (rows_inserted % kProgressInterval == 0) {
      out << "Processed " << rows_inserted << " rows...\n";
    }
  }

  // Ensure all pending operations are finished before checking errors.
  KUDU_RETURN_NOT_OK(session->Flush());

  infile.close();

  // Check for errors
  if (session->CountPendingErrors() > 0) {
    vector<KuduError*> errors;
    bool overflow;
    session->GetPendingErrors(&errors, &overflow);
    error_count += static_cast<int64_t>(errors.size());

    cerr << "\nErrors occurred during insertion:" << "\n";
    int displayed_errors = 0;
    for (const auto* error : errors) {
      if (displayed_errors < 10) {  // Only show first 10 errors
        cerr << "  - " << error->status().ToString() << "\n";
        displayed_errors++;
      }
      delete error;
    }

    if (errors.size() > 10) {
      cerr << "  ... and " << (errors.size() - 10) << " more errors" << "\n";
    }

    if (overflow) {
      cerr << "  - Error buffer overflowed; some errors were discarded" << "\n";
    }
  }

  if (error_count == 0) {
    out << "\n[OK] Successfully processed " << rows_inserted << " rows\n";
  } else {
    cout << "\n[WARN] Processed " << rows_inserted
         << " rows with " << error_count << " error(s)\n";
  }
  result.rows_read = rows_read;
  result.rows_inserted = rows_inserted;
  result.error_count = error_count;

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
  out << "Connecting to Kudu master at: " << g_config.master_address << '\n';

  // Create Kudu client
  shared_ptr<KuduClient> client;
  Status s = KuduClientBuilder()
    .add_master_server_addr(g_config.master_address)
    .Build(&client);

  if (!s.ok()) {
    cerr << "Error creating Kudu client: " << s.ToString() << "\n";
    return 1;
  }

  out << "[OK] Connected to Kudu master\n\n";

  // Create the table
  s = CreateTable(client);
  if (!s.ok()) {
    cerr << "Error creating table: " << s.ToString() << "\n";
    return 1;
  }

  // Start timer
  const auto start_time = std::chrono::high_resolution_clock::now();

  // Insert data from file
  IngestResult ingest_result;
  s = InsertDataFromFile(client, g_config.file_path, ingest_result);
  if (!s.ok()) {
    cerr << "Error inserting data: " << s.ToString() << "\n";
    return 1;
  }

  // Stop timer and calculate duration
  const auto end_time = std::chrono::high_resolution_clock::now();
  const auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);
  const double seconds = duration.count() / 1000.0;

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

  return ingest_result.error_count == 0 ? 0 : 1;
}
