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

#pragma once

#include <array>
#include <cstring>

namespace ingest_schema {

enum class FieldType {
  kInt16,
  kInt32,
  kInt64,
  kString,
  kUnixTimeMicros,
};

struct ColumnSpec {
  const char* name;
  FieldType field_type;
};

inline constexpr std::array<ColumnSpec, 105> kColumns = {{
    {"WatchID", FieldType::kInt64},
    {"JavaEnable", FieldType::kInt16},
    {"Title", FieldType::kString},
    {"GoodEvent", FieldType::kInt16},
    {"EventTime", FieldType::kUnixTimeMicros},
    {"EventDate", FieldType::kInt32},
    {"CounterID", FieldType::kInt32},
    {"ClientIP", FieldType::kInt32},
    {"RegionID", FieldType::kInt32},
    {"UserID", FieldType::kInt64},
    {"CounterClass", FieldType::kInt16},
    {"OS", FieldType::kInt16},
    {"UserAgent", FieldType::kInt16},
    {"URL", FieldType::kString},
    {"Referer", FieldType::kString},
    {"IsRefresh", FieldType::kInt16},
    {"RefererCategoryID", FieldType::kInt16},
    {"RefererRegionID", FieldType::kInt32},
    {"URLCategoryID", FieldType::kInt16},
    {"URLRegionID", FieldType::kInt32},
    {"ResolutionWidth", FieldType::kInt16},
    {"ResolutionHeight", FieldType::kInt16},
    {"ResolutionDepth", FieldType::kInt16},
    {"FlashMajor", FieldType::kInt16},
    {"FlashMinor", FieldType::kInt16},
    {"FlashMinor2", FieldType::kString},
    {"NetMajor", FieldType::kInt16},
    {"NetMinor", FieldType::kInt16},
    {"UserAgentMajor", FieldType::kInt16},
    {"UserAgentMinor", FieldType::kString},
    {"CookieEnable", FieldType::kInt16},
    {"JavascriptEnable", FieldType::kInt16},
    {"IsMobile", FieldType::kInt16},
    {"MobilePhone", FieldType::kInt16},
    {"MobilePhoneModel", FieldType::kString},
    {"Params", FieldType::kString},
    {"IPNetworkID", FieldType::kInt32},
    {"TraficSourceID", FieldType::kInt16},
    {"SearchEngineID", FieldType::kInt16},
    {"SearchPhrase", FieldType::kString},
    {"AdvEngineID", FieldType::kInt16},
    {"IsArtifical", FieldType::kInt16},
    {"WindowClientWidth", FieldType::kInt16},
    {"WindowClientHeight", FieldType::kInt16},
    {"ClientTimeZone", FieldType::kInt16},
    {"ClientEventTime", FieldType::kUnixTimeMicros},
    {"SilverlightVersion1", FieldType::kInt16},
    {"SilverlightVersion2", FieldType::kInt16},
    {"SilverlightVersion3", FieldType::kInt32},
    {"SilverlightVersion4", FieldType::kInt16},
    {"PageCharset", FieldType::kString},
    {"CodeVersion", FieldType::kInt32},
    {"IsLink", FieldType::kInt16},
    {"IsDownload", FieldType::kInt16},
    {"IsNotBounce", FieldType::kInt16},
    {"FUniqID", FieldType::kInt64},
    {"OriginalURL", FieldType::kString},
    {"HID", FieldType::kInt32},
    {"IsOldCounter", FieldType::kInt16},
    {"IsEvent", FieldType::kInt16},
    {"IsParameter", FieldType::kInt16},
    {"DontCountHits", FieldType::kInt16},
    {"WithHash", FieldType::kInt16},
    {"HitColor", FieldType::kString},
    {"LocalEventTime", FieldType::kUnixTimeMicros},
    {"Age", FieldType::kInt16},
    {"Sex", FieldType::kInt16},
    {"Income", FieldType::kInt16},
    {"Interests", FieldType::kInt16},
    {"Robotness", FieldType::kInt16},
    {"RemoteIP", FieldType::kInt32},
    {"WindowName", FieldType::kInt32},
    {"OpenerName", FieldType::kInt32},
    {"HistoryLength", FieldType::kInt16},
    {"BrowserLanguage", FieldType::kString},
    {"BrowserCountry", FieldType::kString},
    {"SocialNetwork", FieldType::kString},
    {"SocialAction", FieldType::kString},
    {"HTTPError", FieldType::kInt16},
    {"SendTiming", FieldType::kInt32},
    {"DNSTiming", FieldType::kInt32},
    {"ConnectTiming", FieldType::kInt32},
    {"ResponseStartTiming", FieldType::kInt32},
    {"ResponseEndTiming", FieldType::kInt32},
    {"FetchTiming", FieldType::kInt32},
    {"SocialSourceNetworkID", FieldType::kInt16},
    {"SocialSourcePage", FieldType::kString},
    {"ParamPrice", FieldType::kInt64},
    {"ParamOrderID", FieldType::kString},
    {"ParamCurrency", FieldType::kString},
    {"ParamCurrencyID", FieldType::kInt16},
    {"OpenstatServiceName", FieldType::kString},
    {"OpenstatCampaignID", FieldType::kString},
    {"OpenstatAdID", FieldType::kString},
    {"OpenstatSourceID", FieldType::kString},
    {"UTMSource", FieldType::kString},
    {"UTMMedium", FieldType::kString},
    {"UTMCampaign", FieldType::kString},
    {"UTMContent", FieldType::kString},
    {"UTMTerm", FieldType::kString},
    {"FromTag", FieldType::kString},
    {"HasGCLID", FieldType::kInt16},
    {"RefererHash", FieldType::kInt64},
    {"URLHash", FieldType::kInt64},
    {"CLID", FieldType::kInt32},
}};

inline constexpr std::array<const char*, 5> kPrimaryKeyColumns = {{
    "CounterID",
    "EventDate",
    "UserID",
    "EventTime",
    "WatchID",
}};

inline const ColumnSpec* FindColumnSpecByName(const char* name) {
  for (const auto& spec : kColumns) {
    if (std::strcmp(spec.name, name) == 0) {
      return &spec;
    }
  }
  return nullptr;
}

}  // namespace ingest_schema
