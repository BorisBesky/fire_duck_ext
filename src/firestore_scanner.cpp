#include "firestore_scanner.hpp"
#include "firestore_paging.hpp"
#include "firestore_types.hpp"
#include "firestore_secrets.hpp"
#include "firestore_settings.hpp"
#include "firestore_logger.hpp"
#include "firestore_error.hpp"
#include "firestore_path_utils.hpp"
#include "firestore_function_docs.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/main/database.hpp"
#include <algorithm>
#include <chrono>

namespace duckdb {

// Cached schema entry with timestamp
struct CachedSchemaEntry {
	std::vector<std::pair<std::string, LogicalType>> schema;
	std::shared_ptr<FirestoreIndexCache> index_cache;
	// Which fields Firestore may be asked to sort by, learned from the same
	// sample that produced the schema.
	std::shared_ptr<FirestoreSchemaAccumulator::OrderingSafety> ordering_safety;
	std::chrono::steady_clock::time_point cached_at;

	bool IsExpired(int64_t ttl_seconds) const {
		if (ttl_seconds == 0) {
			return true; // Cache disabled
		}
		auto age = std::chrono::steady_clock::now() - cached_at;
		return age > std::chrono::seconds(ttl_seconds);
	}
};

static std::unordered_map<std::string, CachedSchemaEntry> &GetSchemaCache() {
	static std::unordered_map<std::string, CachedSchemaEntry> schema_cache;
	return schema_cache;
}

static std::mutex &GetSchemaCacheMutex() {
	static std::mutex schema_cache_mutex;
	return schema_cache_mutex;
}

// Function to clear the schema cache (exposed for testing/manual refresh)
// If collection is empty, clears entire cache. Otherwise clears entries matching the collection.
void ClearFirestoreSchemaCache(const std::string &collection) {
	auto &schema_cache = GetSchemaCache();
	auto &schema_cache_mutex = GetSchemaCacheMutex();
	std::lock_guard<std::mutex> lock(schema_cache_mutex);
	if (collection.empty()) {
		schema_cache.clear();
		FS_LOG_DEBUG("Schema cache cleared (all entries)");
	} else {
		// Clear entries that match the collection (cache key format is "project_id:database_id:collection")
		auto it = schema_cache.begin();
		int cleared = 0;
		while (it != schema_cache.end()) {
			// Check if the cache key ends with ":collection"
			const std::string &key = it->first;
			size_t colon_pos = key.rfind(':'); // Find LAST colon to extract collection
			if (colon_pos != std::string::npos) {
				std::string cached_collection = key.substr(colon_pos + 1);
				if (cached_collection == collection) {
					it = schema_cache.erase(it);
					cleared++;
					continue;
				}
			}
			++it;
		}
		FS_LOG_DEBUG("Schema cache cleared for collection '" + collection + "': " + std::to_string(cleared) +
		             " entries removed");
		if (cleared == 0) {
			FS_LOG_WARN("No cache entries found for collection: " + collection);
		}
	}
}

// Format a pushdown filter for EXPLAIN output
static string FormatPushdownFilter(const FirestorePushdownFilter &f) {
	if (f.is_unary) {
		return f.field_path + " " + f.unary_op;
	}
	if (f.is_in_filter) {
		return f.field_path + " " + f.firestore_op + " [" + std::to_string(f.in_values.size()) + " values]";
	}
	// Format the value compactly
	string val_str;
	if (f.firestore_value.contains("stringValue")) {
		val_str = "'" + f.firestore_value["stringValue"].get<string>() + "'";
	} else if (f.firestore_value.contains("integerValue")) {
		val_str = f.firestore_value["integerValue"].get<string>();
	} else if (f.firestore_value.contains("doubleValue")) {
		val_str = std::to_string(f.firestore_value["doubleValue"].get<double>());
	} else if (f.firestore_value.contains("booleanValue")) {
		val_str = f.firestore_value["booleanValue"].get<bool>() ? "true" : "false";
	} else if (f.firestore_value.contains("nullValue")) {
		val_str = "NULL";
	} else {
		val_str = f.firestore_value.dump();
	}
	return f.field_path + " " + f.firestore_op + " " + val_str;
}

// Returns true if the order_by fields have supporting indexes for the query's scope.
// Single-field ordering uses single-field indexes; multi-field ordering requires composite indexes.
// When no index exists (e.g. collection group without explicit index), returns false
// so the caller can skip server-side ordering and let DuckDB sort client-side.
static bool CanOrderByOnServer(const std::vector<OrderByField> &order_by_fields,
                               const FirestoreScanBindData &bind_data) {
	if (order_by_fields.empty()) {
		return false;
	}
	if (!bind_data.index_cache || !bind_data.index_cache->fetch_succeeded) {
		return true; // Conservative: assume ordering works when index info unavailable
	}

	auto scope = bind_data.is_collection_group ? FirestoreIndex::QueryScope::COLLECTION_GROUP
	                                           : FirestoreIndex::QueryScope::COLLECTION;

	if (order_by_fields.size() == 1) {
		// Single-field: use single-field index check
		return HasSingleFieldIndex(order_by_fields[0].field_path, *bind_data.index_cache, scope);
	}

	// Multi-field: requires composite index with matching field order and directions
	return HasCompositeOrderByIndex(order_by_fields, *bind_data.index_cache, scope);
}

// pushdown_complex_filter callback: extracts filter expressions for Firestore pushdown
// but leaves all expressions in the vector so DuckDB re-applies them as post-scan filters.
// This ensures correctness - Firestore filtering is used for performance (reduce network transfer)
// while DuckDB re-verifies every row (handles semantic differences like nulls, empty strings, etc.)
//
// The bind data is reached through get.bind_data rather than the callback's
// bind_data argument: DuckDB main passes that argument as a read-only
// optional_ptr<const FunctionData>, and this callback must write to it.
static void FirestoreComplexFilterPushdownImpl(LogicalGet &get, vector<unique_ptr<Expression>> &filters) {
	auto &bind_data = FirestoreWritableBindData(get.bind_data).Cast<FirestoreScanBindData>();

	if (!bind_data.index_cache || !bind_data.index_cache->fetch_succeeded) {
		return;
	}

	bind_data.candidate_pushdown_filters.clear();

	// Build column_id_map: maps binding.column_index -> original column index in get.names
	// binding.column_index is the position in LogicalGet's column_ids array
	std::vector<idx_t> column_id_map;
	auto &col_ids = get.GetColumnIds();
	column_id_map.reserve(col_ids.size());
	for (auto &cid : col_ids) {
		column_id_map.push_back(cid.GetPrimaryIndex());
	}

	auto column_names = FirestoreNameStrings(get.names);

	for (auto &filter : filters) {
		auto converted = ConvertExpressionToFilters(*filter, FirestoreIndexValue(get.table_index), column_names,
		                                            get.returned_types, column_id_map);
		bind_data.candidate_pushdown_filters.insert(bind_data.candidate_pushdown_filters.end(),
		                                            std::make_move_iterator(converted.begin()),
		                                            std::make_move_iterator(converted.end()));
	}

	// Match against indexes now to populate EXPLAIN output
	if (!bind_data.candidate_pushdown_filters.empty()) {
		bool is_collection_group = !bind_data.collection.empty() && bind_data.collection[0] == '~';
		auto result =
		    MatchFiltersToIndexes(bind_data.candidate_pushdown_filters, *bind_data.index_cache, is_collection_group);

		if (result.has_pushdown()) {
			string info;
			for (auto &f : result.pushed_filters) {
				if (!info.empty()) {
					info += ", ";
				}
				info += FormatPushdownFilter(f);
			}
			// Prepend filter info, preserving any ORDER BY/LIMIT pushdown info
			// already set by the optimizer extension
			auto &existing = get.extra_info.file_filters;
			if (!existing.empty()) {
				existing = "Firestore Pushed Filters: " + info + " | " + existing;
			} else {
				existing = "Firestore Pushed Filters: " + info;
			}
		}
	}

	// IMPORTANT: Do NOT remove any expressions from the filters vector.
	// By leaving them all in place, DuckDB will apply them as post-scan filters,
	// ensuring correctness regardless of Firestore's filtering semantics.
}

// The pushdown_complex_filter callback takes FunctionData * on DuckDB 1.5 and
// 2.0, and optional_ptr<const FunctionData> on DuckDB main. Both overloads are
// declared; assigning to pushdown_complex_filter picks the one matching the
// version being built against.
struct FirestoreComplexFilterPushdown {
	static void Callback(ClientContext &, LogicalGet &get, FunctionData *, vector<unique_ptr<Expression>> &filters) {
		FirestoreComplexFilterPushdownImpl(get, filters);
	}
	static void Callback(ClientContext &, LogicalGet &get, optional_ptr<const FunctionData>,
	                     vector<unique_ptr<Expression>> &filters) {
		FirestoreComplexFilterPushdownImpl(get, filters);
	}
};

static std::string TrimWhitespace(const std::string &s) {
	size_t start = s.find_first_not_of(" \t\r\n");
	if (start == std::string::npos) {
		return "";
	}
	size_t end = s.find_last_not_of(" \t\r\n");
	return s.substr(start, end - start + 1);
}

static bool TryGetDocPathOrderType(const std::string &order_by, DocPathOrderType &out_order) {
	std::string trimmed = TrimWhitespace(order_by);
	if (trimmed.empty() || trimmed.find(',') != std::string::npos) {
		return false;
	}

	size_t space = trimmed.find(' ');
	std::string field_name = space == std::string::npos ? trimmed : trimmed.substr(0, space);
	if (field_name != "__document_id") {
		return false;
	}

	std::string direction = space == std::string::npos ? "" : TrimWhitespace(trimmed.substr(space + 1));
	if (direction.empty() || direction == "ASC" || direction == "asc" || direction == "ASCENDING" ||
	    direction == "ascending") {
		out_order = DocPathOrderType::ASCENDING;
		return true;
	}
	if (direction == "DESC" || direction == "desc" || direction == "DESCENDING" || direction == "descending") {
		out_order = DocPathOrderType::DESCENDING;
		return true;
	}
	return false;
}

static bool TryGetDocPathOrderType(const std::vector<OrderByField> &order_by_fields, DocPathOrderType &out_order) {
	if (order_by_fields.size() != 1) {
		return false;
	}
	if (order_by_fields[0].field_path != "__document_id") {
		return false;
	}
	out_order =
	    order_by_fields[0].direction == "DESCENDING" ? DocPathOrderType::DESCENDING : DocPathOrderType::ASCENDING;
	return true;
}

static void SortDocPathIds(std::vector<std::string> &ids, DocPathOrderType order) {
	if (order == DocPathOrderType::NONE) {
		return;
	}
	std::sort(ids.begin(), ids.end());
	if (order == DocPathOrderType::DESCENDING) {
		std::reverse(ids.begin(), ids.end());
	}
}

static std::vector<std::string> FetchDocPathIds(FirestoreClient &client, const std::string &document_path) {
	std::vector<std::string> ids;
	std::optional<std::string> page_token;
	do {
		auto page = client.ListCollectionIdsPage(document_path, page_token, 100);
		for (auto &id : page.collection_ids) {
			ids.push_back(id);
		}

		if (page.next_page_token.empty()) {
			page_token.reset();
		} else {
			page_token = page.next_page_token;
		}
	} while (page_token.has_value());

	return ids;
}

// Parse columns:={'name': 'TYPE', ...} into the bind data, bypassing schema
// inference. Mirrors read_json's "columns" handling
// (duckdb/extension/json/json_multi_file_info.cpp).
static void ParseColumnsOverride(ClientContext &context, const Value &value, FirestoreScanBindData &bind_data) {
	auto &struct_type = value.type();
	if (struct_type.id() != LogicalTypeId::STRUCT) {
		throw BinderException("firestore_scan \"columns\" parameter requires a struct as input, e.g. "
		                      "columns:={'id': 'VARCHAR', 'score': 'BIGINT'}");
	}
	auto &struct_children = StructValue::GetChildren(value);
	for (idx_t i = 0; i < struct_children.size(); i++) {
		auto &name = StructType::GetChildName(struct_type, i);
		auto &type_val = struct_children[i];
		if (type_val.IsNull()) {
			throw BinderException("firestore_scan \"columns\" type specification cannot be NULL (column '%s')", name);
		}
		if (type_val.type().id() != LogicalTypeId::VARCHAR) {
			throw BinderException("firestore_scan \"columns\" type specification must be VARCHAR (column '%s')", name);
		}
		if (name == "__document_id") {
			// Always emitted as the first column; listing it again would duplicate it.
			throw BinderException("firestore_scan \"columns\" must not include '__document_id'; it is always present");
		}
		bind_data.column_names.push_back(FirestoreNameString(name));
		bind_data.column_types.push_back(TransformStringToLogicalType(StringValue::Get(type_val), context));
	}
	if (bind_data.column_names.empty()) {
		throw BinderException("firestore_scan \"columns\" parameter needs at least one column");
	}
	bind_data.has_columns_override = true;
}

// Walk the fields a document carries that the schema does not know about.
// Both sides are sorted -- nlohmann::json objects are std::map-backed so they
// iterate in key order, and sorted_known_columns is sorted at bind time -- so
// this is a single linear merge with no hashing and no allocation.
template <typename FN>
static void ForEachUnmappedField(const json &fields, const std::vector<std::string> &sorted_known, FN &&callback) {
	if (!fields.is_object()) {
		return;
	}
	auto known_it = sorted_known.begin();
	const auto known_end = sorted_known.end();
	for (auto it = fields.begin(); it != fields.end(); ++it) {
		const std::string &name = it.key();
		while (known_it != known_end && *known_it < name) {
			++known_it;
		}
		if (known_it != known_end && *known_it == name) {
			++known_it; // known column; each name appears once on either side
			continue;
		}
		callback(name, it.value());
	}
}

// Append the optional __unmapped catch-all column and record the sorted column
// list used to spot fields a document has but the schema does not. Must run on
// every path that produces a schema: columns override, cache hit, and fresh
// inference alike.
static void FinalizeScanSchema(FirestoreScanBindData &bind_data, vector<LogicalType> &return_types,
                               vector<FirestoreName> &names) {
	bind_data.sorted_known_columns = bind_data.column_names;
	std::sort(bind_data.sorted_known_columns.begin(), bind_data.sorted_known_columns.end());

	if (bind_data.unmapped_column) {
		// Not added to column_names: that vector maps 1:1 onto Firestore fields.
		// FirestoreScanFunction recognises this column by its index being past the
		// end of column_names.
		names.push_back("__unmapped");
		return_types.push_back(bind_data.map_encoding == FirestoreMapEncoding::VARIANT ? LogicalType::VARIANT()
		                                                                               : LogicalType::JSON());
	}
}

void RegisterFirestoreScanFunction(ExtensionLoader &loader) {
	TableFunction scan_func("firestore_scan", {LogicalType::VARCHAR}, // collection name (required)
	                        FirestoreScanFunction, FirestoreScanBind, FirestoreScanInitGlobal, FirestoreScanInitLocal);

	// Add named parameters
	FirestoreAddNamedParameters(scan_func, {
	                                           {"project_id", LogicalType::VARCHAR},
	                                           {"credentials", LogicalType::VARCHAR},
	                                           {"api_key", LogicalType::VARCHAR},
	                                           {"database", LogicalType::VARCHAR},
	                                           {"scan_limit", LogicalType::BIGINT},
	                                           {"order_by", LogicalType::VARCHAR},
	                                           {"show_missing", LogicalType::BOOLEAN},
	                                           {"orderby_pushdown", LogicalType::BOOLEAN},
	                                           {"map_encoding", LogicalType::VARCHAR},
	                                           {"schema_sample_size", LogicalType::BIGINT},
	                                           {"unmapped_column", LogicalType::BOOLEAN},
	                                           {"page_size", LogicalType::BIGINT},
	                                           // Struct of column name -> type string, e.g. columns:={'id':'VARCHAR'}.
	                                           // ANY because the struct's own type varies per call (same as read_json).
	                                           {"columns", LogicalType::ANY},
	                                       });

	// Enable projection pushdown for efficiency
	scan_func.projection_pushdown = true;

	// Use complex filter pushdown: this lets us extract filter info for Firestore queries
	// while leaving all expressions for DuckDB to re-verify (ensuring correct results)
	scan_func.pushdown_complex_filter = FirestoreComplexFilterPushdown::Callback;

	RegisterDocumentedTableFunction(
	    loader, scan_func,
	    {{"collection"},
	     "Read a Firestore collection as a table: one row per document, with __document_id plus columns inferred "
	     "from sampled documents. The path may name a nested collection ('users/u1/orders'), every collection with "
	     "one name ('~orders', a collection-group query), or a document ('users/u1'), which lists that document's "
	     "subcollection IDs instead. WHERE filters, ORDER BY ... LIMIT, the projection and COUNT(*) are pushed down to "
	     "Firestore where possible. With API-key or Firebase-user auth, pass show_missing := false.",
	     "SELECT __document_id, name FROM firestore_scan('users', show_missing := false) WHERE status = 'active';",
	     {"firestore", "read"}});
}

unique_ptr<FunctionData> FirestoreScanBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<FirestoreName> &names) {
	auto result = make_uniq<FirestoreScanBindData>();

	// Get collection name (required first positional argument)
	result->collection = input.inputs[0].GetValue<string>();
	FS_LOG_DEBUG("[DEBUG-BIND] collection='" + result->collection + "'");

	// Process named parameters
	std::optional<std::string> project_id;
	std::optional<std::string> credentials_path;
	std::optional<std::string> api_key;
	std::optional<std::string> database_id;

	for (auto &kv : input.named_parameters) {
		if (kv.first == "project_id") {
			project_id = kv.second.GetValue<string>();
		} else if (kv.first == "credentials") {
			credentials_path = kv.second.GetValue<string>();
		} else if (kv.first == "api_key") {
			api_key = kv.second.GetValue<string>();
		} else if (kv.first == "database") {
			database_id = kv.second.GetValue<string>();
		} else if (kv.first == "scan_limit") {
			result->limit = kv.second.GetValue<int64_t>();
		} else if (kv.first == "order_by") {
			result->order_by = kv.second.GetValue<string>();
			result->parsed_order_by = ParseOrderByString(result->order_by.value());
		} else if (kv.first == "show_missing") {
			result->show_missing = kv.second.GetValue<bool>();
		} else if (kv.first == "orderby_pushdown") {
			result->orderby_pushdown = kv.second.GetValue<bool>();
		} else if (kv.first == "map_encoding") {
			result->map_encoding = ParseMapEncoding(StringUtil::Lower(kv.second.GetValue<string>()));
		} else if (kv.first == "schema_sample_size") {
			result->schema_sample_size = kv.second.GetValue<int64_t>();
		} else if (kv.first == "unmapped_column") {
			result->unmapped_column = kv.second.GetValue<bool>();
		} else if (kv.first == "page_size") {
			const int64_t requested = kv.second.GetValue<int64_t>();
			const int64_t clamped = ClampFirestorePageSize(requested);
			if (clamped != requested) {
				FS_LOG_WARN("page_size " + std::to_string(requested) + " is outside Firestore's range (" +
				            std::to_string(FIRESTORE_MIN_PAGE_SIZE) + "-" + std::to_string(FIRESTORE_MAX_PAGE_SIZE) +
				            "); using " + std::to_string(clamped));
			}
			result->page_size = clamped;
		} else if (kv.first == "columns") {
			ParseColumnsOverride(context, kv.second, *result);
		}
	}

	// Resolve credentials from various sources
	result->credentials = ResolveFirestoreCredentials(context, project_id, credentials_path, api_key, database_id);

	if (!result->credentials) {
		throw BinderException(
		    "No Firestore credentials found. Provide credentials parameter, "
		    "create a secret with CREATE SECRET, or set GOOGLE_APPLICATION_CREDENTIALS environment variable.");
	}

	// Detect document paths (even number of segments like "users/uid" or "artifacts/default-app-id").
	// Return a single __document_id column and defer subcollection lookup until execution time.
	if (IsFirestoreDocumentPathCollection(result->collection)) {
		// Return subcollection names as virtual __document_id rows.
		result->is_document_path = true;
		DocPathOrderType docpath_order = DocPathOrderType::NONE;
		bool has_supported_docpath_order = result->order_by.has_value()
		                                       ? TryGetDocPathOrderType(result->order_by.value(), docpath_order)
		                                       : TryGetDocPathOrderType(result->parsed_order_by, docpath_order);
		if (result->order_by.has_value() || !result->parsed_order_by.empty()) {
			if (!has_supported_docpath_order) {
				throw BinderException(
				    "Document-path scans only support order_by on __document_id with an optional ASC/DESC direction");
			}
			result->docpath_named_order = docpath_order;
		}

		names.push_back("__document_id");
		return_types.push_back(LogicalType::VARCHAR);
		return std::move(result);
	}

	// __document_id is this extension's name for the document's resource name,
	// which Firestore calls __name__. An ordering has to go out under the
	// server's name: Firestore drops documents that lack the ordering field,
	// and no document has a field called __document_id, so ordering by it
	// returned an empty scan rather than the collection in id order.
	//
	// Document-path scans returned above. There __document_id names a
	// subcollection rather than a document, and is sorted locally.
	for (auto &field : result->parsed_order_by) {
		if (field.field_path == "__document_id") {
			field.field_path = "__name__";
		}
	}

	// An explicit schema means no inference at all -- and no bind-time sampling
	// request. column_names/column_types were filled by ParseColumnsOverride.
	if (result->has_columns_override) {
		names.push_back("__document_id");
		return_types.push_back(LogicalType::VARCHAR);
		for (idx_t i = 0; i < result->column_names.size(); i++) {
			names.emplace_back(result->column_names[i]);
			return_types.push_back(result->column_types[i]);
		}
		// No index metadata is fetched here, so filter pushdown stays disabled and
		// DuckDB applies every predicate itself -- correct, just not pushed down.
		FinalizeScanSchema(*result, return_types, names);
		return std::move(result);
	}

	int64_t sample_size = result->schema_sample_size.has_value() ? result->schema_sample_size.value()
	                                                             : FirestoreSettings::SchemaSampleSize(context);
	// Collapse every "sample everything" spelling to one value so equivalent
	// requests share a cache entry.
	if (sample_size <= 0) {
		sample_size = FirestoreSettings::kSampleAllDocuments;
	}

	// Everything that changes the inferred schema belongs in the key, or a later
	// query in the same session silently reuses the wrong one. show_missing was
	// missing here before: it changes which documents inference sees.
	std::string cache_key = result->credentials->project_id + ":" + result->credentials->database_id + ":" +
	                        MapEncodingName(result->map_encoding) + ":" + std::to_string(sample_size) + ":" +
	                        (result->show_missing ? "sm1" : "sm0") + ":" + (result->unmapped_column ? "um1" : "um0") +
	                        ":" + result->collection;
	int64_t ttl_seconds = FirestoreSettings::SchemaCacheTTLSeconds(context);
	{
		auto &schema_cache = GetSchemaCache();
		auto &schema_cache_mutex = GetSchemaCacheMutex();
		std::lock_guard<std::mutex> lock(schema_cache_mutex);
		auto it = schema_cache.find(cache_key);
		if (it != schema_cache.end() && !it->second.IsExpired(ttl_seconds)) {
			// Check if cached schema is empty (collection was empty when cached)
			// If so, remove stale entry and re-infer to get fresh error
			if (it->second.schema.empty()) {
				FS_LOG_DEBUG("Removing empty cached schema for collection: " + result->collection);
				schema_cache.erase(it);
				// Fall through to re-infer schema
			} else {
				// Schema found in cache and not expired, use it
				FS_LOG_DEBUG("Schema found in cache for collection: " + result->collection);
				FS_LOG_DEBUG("Cache key: " + cache_key);
				FS_LOG_DEBUG("Schema cache hit, columns: " + std::to_string(it->second.schema.size()));

				// Always include __document_id as first column
				names.push_back("__document_id");
				return_types.push_back(LogicalType::VARCHAR);

				for (const auto &[col_name, col_type] : it->second.schema) {
					names.emplace_back(col_name);
					return_types.push_back(col_type);
					result->column_names.push_back(col_name);
					result->column_types.push_back(col_type);
				}

				result->ordering_safety = it->second.ordering_safety;

				// Also restore index cache if available
				if (it->second.index_cache) {
					result->index_cache = it->second.index_cache;
					FS_LOG_DEBUG("Index cache restored from cache");
				}

				FinalizeScanSchema(*result, return_types, names);
				return std::move(result);
			}
		} else if (it != schema_cache.end()) {
			// Cache entry expired, remove it
			FS_LOG_DEBUG("Schema cache expired for collection: " + result->collection);
			schema_cache.erase(it);
		}
	}

	// Create client and infer schema from collection
	FirestoreClient client(result->credentials, context);
	// The sampling request runs before any LIMIT or filter, so it honours the
	// same page size as the scan itself.
	const int64_t bind_page_size =
	    result->page_size.has_value() ? result->page_size.value() : FirestoreSettings::PageSize(context);
	FirestoreSchemaAccumulator::OrderingSafety ordering_safety;
	auto schema = client.InferSchema(result->collection, sample_size, result->show_missing, result->map_encoding,
	                                 bind_page_size, &ordering_safety);
	result->ordering_safety = std::make_shared<FirestoreSchemaAccumulator::OrderingSafety>(std::move(ordering_safety));

	// Check if collection exists (has documents)
	if (schema.empty()) {
		// When show_missing is enabled, an empty schema means all documents are phantom
		// (no fields, only subcollections). Return only __document_id column so users
		// can discover document IDs.
		if (result->show_missing) {
			FS_LOG_DEBUG("Collection '" + result->collection +
			             "' contains only phantom/missing documents (no fields). "
			             "Returning __document_id only.");
		} else {
			bool is_collection_group = !result->collection.empty() && result->collection[0] == '~';
			std::string collection_type = is_collection_group ? "Collection group" : "Collection";
			std::string display_name = is_collection_group ? result->collection.substr(1) : result->collection;

			FirestoreErrorContext ctx;
			ctx.withCollection(result->collection).withProject(result->credentials->project_id).withOperation("scan");

			throw FirestoreNotFoundError(
			    FirestoreErrorCode::NOT_FOUND_COLLECTION,
			    collection_type + " '" + display_name + "' does not exist or contains no documents.", ctx);
		}
	}

	// Always include __document_id as first column
	names.push_back("__document_id");
	return_types.push_back(LogicalType::VARCHAR);

	// Add inferred columns
	for (const auto &[col_name, col_type] : schema) {
		names.emplace_back(col_name);
		return_types.push_back(col_type);
		result->column_names.push_back(col_name);
		result->column_types.push_back(col_type);
	}

	// Fetch index metadata for filter pushdown
	result->index_cache = std::make_shared<FirestoreIndexCache>();
	// The index-metadata endpoints live on the Firestore Admin API, which is gated by
	// Google Cloud IAM (not Security Rules). Only a service account can authenticate to
	// it; an API key or Firebase user ID token always gets 403. Skip the doomed request
	// for those auth types and assume Firestore's default single-field indexes.
	if (result->credentials->type != FirestoreAuthType::SERVICE_ACCOUNT) {
		FS_LOG_DEBUG("Skipping Admin API index fetch for non-service-account auth; "
		             "assuming default single-field indexes.");
		result->index_cache->fetch_succeeded = true;
		result->index_cache->default_single_field_enabled = true;
	} else {
		try {
			// Determine collection ID for index lookup
			std::string collection_id = result->collection;
			if (!collection_id.empty() && collection_id[0] == '~') {
				collection_id = collection_id.substr(1);
			}
			// For nested paths like "users/user1/orders", use the last segment
			size_t last_slash = collection_id.rfind('/');
			if (last_slash != std::string::npos) {
				collection_id = collection_id.substr(last_slash + 1);
			}

			result->index_cache->composite_indexes = client.FetchCompositeIndexes(collection_id);
			result->index_cache->default_single_field_enabled = client.CheckDefaultSingleFieldIndexes();
			result->index_cache->fetch_succeeded = true;
			FS_LOG_DEBUG("Index cache populated: " + std::to_string(result->index_cache->composite_indexes.size()) +
			             " composite indexes, default_single_field=" +
			             (result->index_cache->default_single_field_enabled ? "true" : "false"));
		} catch (const InterruptException &) {
			// Raised while waiting to retry a request: the query is being
			// cancelled, which none of the fallbacks here should absorb.
			throw;
		} catch (const std::exception &e) {
			// Admin API unavailable (e.g. emulator, insufficient permissions).
			// Assume Firestore's default single-field indexes exist for every field.
			// Composite index queries may fail at RunQuery time, but the existing
			// fallback (catch in InitGlobal) handles that gracefully.
			FS_LOG_WARN("Failed to fetch indexes (Admin API unavailable): " + std::string(e.what()) +
			            ". Assuming default single-field indexes.");
			result->index_cache->fetch_succeeded = true;
			result->index_cache->default_single_field_enabled = true;
		}
	}

	FinalizeScanSchema(*result, return_types, names);

	// Store schema and index cache for future queries
	{
		auto &schema_cache = GetSchemaCache();
		auto &schema_cache_mutex = GetSchemaCacheMutex();
		std::lock_guard<std::mutex> lock(schema_cache_mutex);
		CachedSchemaEntry entry;
		entry.schema = schema;
		entry.index_cache = result->index_cache;
		entry.ordering_safety = result->ordering_safety;
		entry.cached_at = std::chrono::steady_clock::now();
		schema_cache[cache_key] = std::move(entry);
		FS_LOG_DEBUG("Schema cached for: " + cache_key);
	}

	return std::move(result);
}

// Whether this scan can be answered by counting instead of by reading.
//
// When DuckDB asks the scan for no columns at all -- count(*), or anything
// else that only needs to know how many rows there are -- the documents
// themselves cannot influence the result, so the row count is the whole
// answer and :runAggregationQuery can supply it in one request.
//
// The conditions are about the count meaning exactly what a scan would have
// produced:
//   - The scan feeds nothing but a bare COUNT(*), as recognised by the
//     optimizer extension. Anything reading a value needs that value fetched.
//   - No candidate filters. A filter would need its column projected (which
//     the previous condition already rules out), but say so directly rather
//     than lean on that.
//   - Not a document-path scan, whose rows are subcollection ids rather than
//     documents.
//   - Phantom documents must not be at stake. Aggregation queries never count
//     documents that exist only to parent a subcollection, whereas a scan with
//     show_missing returns them as rows. Collection groups never included them
//     in the first place, so they are always safe.
static bool CanAnswerWithCount(const FirestoreScanBindData &bind_data, const FirestoreScanGlobalState &global_state) {
	if (!bind_data.count_star_only) {
		return false;
	}
	if (!bind_data.candidate_pushdown_filters.empty()) {
		return false;
	}
	if (bind_data.is_document_path) {
		return false;
	}
	if (bind_data.show_missing && !bind_data.is_collection_group) {
		FS_LOG_DEBUG("Not counting server-side because show_missing includes documents an aggregation query would "
		             "not count; pass show_missing:=false to allow it");
		return false;
	}
	(void)global_state;
	return true;
}

// Work out which document fields Firestore needs to send for this scan.
//
// __document_id needs no field: it comes from the document's resource name,
// which every response carries. A projection that reaches the __unmapped
// catch-all cannot be masked at all -- that column is defined as "every field
// the schema does not cover", so restricting the response would empty it by
// construction.
static FirestoreProjection ResolveProjection(const FirestoreScanBindData &bind_data) {
	FirestoreProjection projection;
	for (const auto src_col : bind_data.projected_columns) {
		if (src_col == COLUMN_IDENTIFIER_ROW_ID) {
			continue;
		}
		if (src_col >= bind_data.column_names.size()) {
			return FirestoreProjection {};
		}
		projection.field_paths.push_back(bind_data.column_names[src_col]);
	}
	projection.masked = true;
	return projection;
}

// Whether this scan can be split across threads by document-name range.
//
// Range partitioning is only exact under fairly narrow conditions, and every
// one of them is about the parallel scan returning the same rows as the
// sequential one:
//   - Ranges are cursors on __name__, which only :runQuery supports. A scan
//     with show_missing returns phantom documents, which runQuery never does,
//     so those two do not agree. Collection groups are excluded for a
//     different reason: their names span parent paths, which this scheme does
//     not know how to cut.
//   - An ORDER BY would be undone by reading ranges concurrently, and a LIMIT
//     cannot be enforced per range. Both are cheap scans anyway.
//   - A pushed filter needs its own orderBy on the filtered field, which
//     conflicts with ordering by __name__ for the range cursors.
//   - A count needs no documents at all, and a document-path scan reads
//     subcollection ids rather than documents.
static bool CanScanInParallel(const FirestoreScanBindData &bind_data, const std::vector<OrderByField> &order_by,
                              const std::optional<int64_t> &limit, bool pushdown_active, idx_t max_threads) {
	if (max_threads <= 1) {
		return false;
	}
	if (bind_data.is_document_path || bind_data.is_collection_group || bind_data.count_star_only) {
		return false;
	}
	if (bind_data.show_missing) {
		FS_LOG_DEBUG("Not scanning in parallel because show_missing includes documents the range queries would not "
		             "return; pass show_missing:=false to allow it");
		return false;
	}
	if (!order_by.empty() || limit.has_value()) {
		return false;
	}
	return !pushdown_active && bind_data.candidate_pushdown_filters.empty();
}

// Feed a response's weight back to the paging policy, so a page heavier than
// the byte budget makes the next request smaller.
static void ObservePageWeight(FirestoreScanGlobalState &global_state, const FirestoreListResponse &response,
                              const std::string &collection) {
	if (!global_state.page_policy.ObserveResponse(static_cast<int64_t>(response.documents.size()),
	                                              response.response_bytes)) {
		return;
	}
	FS_LOG_WARN("A Firestore page for '" + collection + "' weighed " + std::to_string(response.response_bytes) +
	            " bytes, over the " + std::to_string(global_state.page_policy.ByteBudget()) +
	            " byte budget; requesting " + std::to_string(global_state.page_policy.CurrentPageSize()) +
	            " documents per page from here on. Set page_size (or firestore_page_size) to choose a size "
	            "yourself, or firestore_page_byte_budget to move the ceiling.");
}

// Issue the first request of an unfiltered scan and record whichever
// pagination state that transport uses.
//
// Collection groups have to go through runQuery, which has no page tokens:
// their continuation is a startAt cursor rebuilt from the last document, so
// they share the scan loop's cursor path (uses_run_query). Plain collections
// use documents.list page tokens. Before this, collection-group scans issued
// one request and stopped, silently truncating at the page size.
static FirestoreListResponse StartUnfilteredScan(FirestoreScanBindData &bind_data,
                                                 FirestoreScanGlobalState &global_state,
                                                 const std::vector<OrderByField> &order_by, int64_t page_size,
                                                 bool can_order) {
	global_state.query_page_size = page_size;

	if (bind_data.is_collection_group) {
		const std::string collection_id = bind_data.collection.substr(1);
		const std::vector<OrderByField> server_order_by = can_order ? order_by : std::vector<OrderByField>();
		json structured_query = BuildCollectionGroupStructuredQuery(collection_id, server_order_by, page_size);
		ApplyProjectionToStructuredQuery(structured_query, global_state.projection);

		global_state.structured_query = structured_query;
		global_state.uses_run_query = true;
		global_state.next_page_token = ""; // runQuery paginates by cursor

		auto response = global_state.client->RunQuery(bind_data.collection, structured_query, true);
		global_state.last_page_was_full = (static_cast<int64_t>(response.documents.size()) >= page_size);
		FS_LOG_DEBUG("Collection group scan returned " + std::to_string(response.documents.size()) +
		             " documents in its first page");
		return response;
	}

	FirestoreQuery query;
	query.show_missing = bind_data.show_missing;
	query.page_size = page_size;
	query.projection = global_state.projection;
	if (can_order) {
		query.order_by = FormatOrderByForREST(order_by);
	} else if (!order_by.empty()) {
		FS_LOG_DEBUG("Skipping server-side order_by (no supporting index); DuckDB will sort client-side");
	}

	auto response = global_state.client->ListDocuments(bind_data.collection, query);
	global_state.next_page_token = response.next_page_token;
	return response;
}

unique_ptr<GlobalTableFunctionState> FirestoreScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->CastNoConst<FirestoreScanBindData>();

	// Store projection info - which columns DuckDB wants
	// Column 0 is always __document_id, so we adjust column IDs by -1
	// Note: input.column_ids may contain COLUMN_IDENTIFIER_ROW_ID for rowid requests
	bind_data.projected_columns.clear();
	for (auto col_id : input.column_ids) {
		if (col_id == COLUMN_IDENTIFIER_ROW_ID) {
			// DuckDB is requesting rowid - map to our __document_id
			bind_data.projected_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
		} else if (col_id == 0) {
			// __document_id column (our column 0)
			bind_data.projected_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
		} else {
			// Regular column - adjust for __document_id offset
			bind_data.projected_columns.push_back(col_id - 1);
		}
	}

	auto global_state = make_uniq<FirestoreScanGlobalState>();

	// The named parameter wins over the session setting, matching how
	// scan_limit and schema_sample_size resolve.
	const int64_t configured_page_size =
	    bind_data.page_size.has_value() ? bind_data.page_size.value() : FirestoreSettings::PageSize(context);
	global_state->page_policy =
	    FirestorePageSizePolicy(configured_page_size, FirestoreSettings::PageByteBudget(context));
	global_state->projection = ResolveProjection(bind_data);
	FS_LOG_DEBUG("InitGlobal: " + std::to_string(global_state->projection.field_paths.size()) +
	             " projected field(s), masked=" + std::to_string(global_state->projection.masked) +
	             ", keys_only=" + std::to_string(global_state->projection.KeysOnly()));

	// Document path mode: fetch all subcollection IDs, sort, then truncate to limit.
	if (bind_data.is_document_path) {
		global_state->is_document_path = true;
		global_state->client = make_uniq<FirestoreClient>(bind_data.credentials, context);

		auto order = bind_data.docpath_named_order;
		// Only apply limit at scan level when we also control ordering.
		// If order is NONE, DuckDB may need all rows for a client-side sort+limit.
		std::optional<int64_t> effective_docpath_limit;
		if (order != DocPathOrderType::NONE) {
			effective_docpath_limit = bind_data.limit.has_value() ? bind_data.limit : bind_data.sql_pushed_limit;
		}

		// Clear SQL pushdown fields — docpath scans are not Firestore document queries.
		bind_data.sql_pushed_order_by.clear();
		bind_data.sql_pushed_limit.reset();

		try {
			global_state->docpath_ids = FetchDocPathIds(*global_state->client, bind_data.collection);
			if (order != DocPathOrderType::NONE) {
				SortDocPathIds(global_state->docpath_ids, order);
			}
			if (effective_docpath_limit.has_value() && effective_docpath_limit.value() >= 0) {
				auto lim = static_cast<size_t>(effective_docpath_limit.value());
				if (global_state->docpath_ids.size() > lim) {
					global_state->docpath_ids.resize(lim);
				}
			}
		} catch (const InterruptException &) {
			throw;
		} catch (...) {
			FS_LOG_ERROR("Failed to list subcollections for document path '" + bind_data.collection +
			             "': an exception was thrown while fetching document path IDs");
			throw FirestoreError("Failed to list subcollections for document path '" + bind_data.collection +
			                     "'. Check Firestore credentials, configuration, and network connectivity.");
		}
		global_state->current_index = 0;
		global_state->finished = global_state->docpath_ids.empty();
		FS_LOG_DEBUG("Document path '" + bind_data.collection + "' has " +
		             std::to_string(global_state->docpath_ids.size()) + " subcollections");
		return std::move(global_state);
	}

	global_state->client = make_uniq<FirestoreClient>(bind_data.credentials, context);

	// Check if this is a collection group query (starts with ~)
	if (!bind_data.collection.empty() && bind_data.collection[0] == '~') {
		bind_data.is_collection_group = true;
	}

	// Process filter pushdown using candidate filters from pushdown_complex_filter callback
	if (!bind_data.candidate_pushdown_filters.empty() && bind_data.index_cache &&
	    bind_data.index_cache->fetch_succeeded) {
		global_state->pushdown_result = MatchFiltersToIndexes(bind_data.candidate_pushdown_filters,
		                                                      *bind_data.index_cache, bind_data.is_collection_group);
	}

	// Compute effective ORDER BY and LIMIT values.
	// Named parameters (order_by, scan_limit) take precedence over SQL-pushed values.
	auto &effective_order_by =
	    !bind_data.parsed_order_by.empty() ? bind_data.parsed_order_by : bind_data.sql_pushed_order_by;
	auto effective_limit = bind_data.limit.has_value() ? bind_data.limit : bind_data.sql_pushed_limit;

	// A limit of zero (or below) asks for no rows, which no request to
	// Firestore is needed to answer. Settle it here so the paths below never
	// see one: the count pushdown in particular passes the limit on as the
	// aggregation's `upTo`, where zero means "no bound" and would count the
	// whole collection.
	if (effective_limit.has_value() && effective_limit.value() <= 0) {
		global_state->finished = true;
		FS_LOG_DEBUG("Scan of '" + bind_data.collection + "' is limited to " + std::to_string(effective_limit.value()) +
		             " rows; returning none without querying Firestore");
		return std::move(global_state);
	}

	// Split the collection across threads when that is exact. Each thread pages
	// through its own key range, so the round trips overlap.
	const idx_t max_threads = static_cast<idx_t>(FirestoreSettings::MaxScanThreads(context));
	if (CanScanInParallel(bind_data, effective_order_by, effective_limit, global_state->pushdown_result.has_pushdown(),
	                      max_threads)) {
		std::string parent_path;
		SplitFirestoreCollectionPath(bind_data.collection, false, parent_path, global_state->collection_id);
		global_state->document_path_prefix = global_state->client->CollectionResourceName(bind_data.collection);

		// More ranges than threads: key distributions are rarely even, and a
		// thread that finishes a light range takes the next one rather than
		// idling while another grinds through a heavy one.
		global_state->key_range_partitions = BuildKeyRangePartitions(static_cast<int64_t>(max_threads) * 4);
		global_state->scan_threads = max_threads;
		FS_LOG_DEBUG("Scanning '" + bind_data.collection + "' with " + std::to_string(max_threads) + " threads over " +
		             std::to_string(global_state->key_range_partitions.size()) + " key ranges");
		return std::move(global_state);
	}

	// A scan that needs no columns is fully described by how many rows it has,
	// so ask Firestore for that number instead of reading the collection.
	if (CanAnswerWithCount(bind_data, *global_state)) {
		// Zero limits were settled above, so a limit here is always positive.
		const int64_t up_to = effective_limit.has_value() ? effective_limit.value() : 0;
		int64_t counted = 0;
		try {
			if (global_state->client->CountDocuments(bind_data.collection, bind_data.is_collection_group, up_to,
			                                         counted)) {
				if (up_to > 0 && counted > up_to) {
					counted = up_to; // upTo is a hint; enforce the limit regardless.
				}
				global_state->counted_rows_remaining = counted;
				global_state->finished = counted <= 0;
				FS_LOG_DEBUG("Answered scan of '" + bind_data.collection + "' with a count of " +
				             std::to_string(counted) + " documents, fetching none");
				return std::move(global_state);
			}
		} catch (const InterruptException &) {
			throw;
		} catch (const std::exception &e) {
			// Aggregation queries are not available everywhere (older
			// emulators, restricted credentials). Reading the documents is
			// slower but always works.
			FS_LOG_DEBUG("Count query failed, scanning instead: " + std::string(e.what()));
		}
	}

	// Build query and fetch initial documents
	FirestoreListResponse response;

	if (global_state->pushdown_result.has_pushdown()) {
		// Build StructuredQuery with WHERE clause. runQuery's from.collectionId must be a
		// single segment; for nested subcollections the parent document path is carried in
		// the request URL (see RunQuery), not in collectionId.
		std::string parent_path;
		std::string collection_id;
		SplitFirestoreCollectionPath(bind_data.collection, bind_data.is_collection_group, parent_path, collection_id);
		FS_LOG_DEBUG("InitGlobal: runQuery parent='" + parent_path + "' collectionId='" + collection_id + "'");

		json sq;
		sq["from"] = {{{"collectionId", collection_id}, {"allDescendants", bind_data.is_collection_group}}};

		// Add WHERE clause
		sq["where"] = BuildWhereClause(global_state->pushdown_result.pushed_filters);

		// Add orderBy - Firestore requires inequality/range filter fields to appear
		// before __name__ in the orderBy clause
		bool can_order = CanOrderByOnServer(effective_order_by, bind_data);
		FS_LOG_DEBUG("InitGlobal: CanOrderByOnServer=" + std::to_string(can_order));

		// If SQL ORDER BY was pushed but can't be sent to the server (no index),
		// we must also clear the SQL pushed limit. Otherwise Firestore returns a
		// limited subset in default order, and DuckDB re-sorts only that subset,
		// producing wrong results.
		if (!can_order && !bind_data.sql_pushed_order_by.empty() && bind_data.sql_pushed_limit.has_value()) {
			FS_LOG_DEBUG("InitGlobal: clearing SQL pushed limit because ORDER BY can't be sent to server");
			bind_data.sql_pushed_limit.reset();
			effective_limit = bind_data.limit.has_value() ? bind_data.limit : bind_data.sql_pushed_limit;
		}

		// Add limit
		const int64_t page_size =
		    global_state->page_policy.NextRequestSize(effective_limit.has_value() ? effective_limit.value() : 0);
		sq["limit"] = page_size;

		if (can_order) {
			sq["orderBy"] = BuildOrderByArray(effective_order_by);
		} else if (!effective_order_by.empty()) {
			FS_LOG_DEBUG("Skipping server-side order_by in pushdown query (no supporting index)");
		}

		if (!sq.contains("orderBy")) {
			// Build orderBy: inequality/range fields first, then __name__ last.
			// Firestore requires inequality filter fields (range, NOT_EQUAL, NOT_IN,
			// IS_NOT_NULL) to appear in orderBy before __name__.
			json order_by_arr = json::array();
			std::set<std::string> added_fields;

			for (auto &f : global_state->pushdown_result.pushed_filters) {
				// Firestore inequality-like operators that require orderBy on the field:
				// - Range: LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL
				// - NOT_EQUAL, NOT_IN
				// - IS_NOT_NULL (unary)
				// Equality operators (EQUAL, IN) do NOT require orderBy.
				bool needs_order = false;
				if (f.is_unary && f.unary_op == "IS_NOT_NULL") {
					needs_order = true;
				} else if (!f.is_unary && !f.is_in_filter) {
					// Check if it's a range or NOT_EQUAL op
					if (f.firestore_op == "LESS_THAN" || f.firestore_op == "LESS_THAN_OR_EQUAL" ||
					    f.firestore_op == "GREATER_THAN" || f.firestore_op == "GREATER_THAN_OR_EQUAL" ||
					    f.firestore_op == "NOT_EQUAL") {
						needs_order = true;
					}
				} else if (f.is_in_filter && f.firestore_op == "NOT_IN") {
					needs_order = true;
				}

				if (needs_order && added_fields.find(f.field_path) == added_fields.end()) {
					order_by_arr.push_back({{"field", {{"fieldPath", f.field_path}}}, {"direction", "ASCENDING"}});
					added_fields.insert(f.field_path);
				}
			}

			// __name__ always last for cursor-based pagination
			order_by_arr.push_back({{"field", {{"fieldPath", "__name__"}}}, {"direction", "ASCENDING"}});

			sq["orderBy"] = order_by_arr;
		}

		// Ask only for the projected fields, widened to cover the orderBy the
		// cursor is rebuilt from. The WHERE clause is evaluated server-side
		// against the whole document, so a filter on a field the query does not
		// select still works.
		ApplyProjectionToStructuredQuery(sq, global_state->projection);

		global_state->structured_query = sq;
		global_state->uses_run_query = true;
		global_state->query_page_size = page_size;

		FS_LOG_DEBUG("Filter pushdown active: " + std::to_string(global_state->pushdown_result.pushed_filters.size()) +
		             " filters pushed to Firestore");
		FS_LOG_DEBUG("InitGlobal: structured_query=" + sq.dump());

		try {
			response = global_state->client->RunQuery(bind_data.collection, sq, bind_data.is_collection_group);
			global_state->next_page_token = ""; // runQuery uses cursor-based pagination
			// Check if this page is full (may need pagination) or partial (we're done)
			global_state->last_page_was_full =
			    (static_cast<int64_t>(response.documents.size()) >= global_state->query_page_size);
			FS_LOG_DEBUG("InitGlobal: RunQuery returned " + std::to_string(response.documents.size()) + " documents");
		} catch (const InterruptException &) {
			throw;
		} catch (const std::exception &e) {
			// Fallback: if runQuery fails, disable pushdown and use ListDocuments
			FS_LOG_WARN("RunQuery with filters failed, falling back to full scan: " + std::string(e.what()));
			global_state->pushdown_result = FirestoreFilterResult {};
			global_state->uses_run_query = false;
			global_state->structured_query = {};
			global_state->pushdown_failed = true;

			// Note: do NOT cap the page size by scan_limit here. The filters that
			// were supposed to run on Firestore will now run client-side in DuckDB,
			// so we need full pages to avoid missing matching documents. The
			// scan_limit is still enforced in FirestoreScanFunction after filtering.
			response = StartUnfilteredScan(bind_data, *global_state, effective_order_by,
			                               global_state->page_policy.NextRequestSize(),
			                               CanOrderByOnServer(effective_order_by, bind_data));
		}
	} else {
		// No filter pushdown - use existing query paths
		bool can_order_fallback = CanOrderByOnServer(effective_order_by, bind_data);

		// If SQL ORDER BY was pushed but can't be sent to server, clear SQL pushed limit
		if (!can_order_fallback && !bind_data.sql_pushed_order_by.empty() && bind_data.sql_pushed_limit.has_value()) {
			FS_LOG_DEBUG(
			    "InitGlobal (no-pushdown): clearing SQL pushed limit because ORDER BY can't be sent to server");
			bind_data.sql_pushed_limit.reset();
			effective_limit = bind_data.limit.has_value() ? bind_data.limit : bind_data.sql_pushed_limit;
		}

		// Only cap the page size by scan_limit when there are no unpushed
		// filters. If DuckDB will filter client-side, we need full pages to
		// avoid missing matches.
		const bool unpushed = !bind_data.candidate_pushdown_filters.empty();
		const int64_t limit_cap = (effective_limit.has_value() && !unpushed) ? effective_limit.value() : 0;

		response = StartUnfilteredScan(bind_data, *global_state, effective_order_by,
		                               global_state->page_policy.NextRequestSize(limit_cap), can_order_fallback);
	}

	ObservePageWeight(*global_state, response, bind_data.collection);

	global_state->documents = std::move(response.documents);
	global_state->current_index = 0;
	global_state->finished = global_state->documents.empty();

	return std::move(global_state);
}

unique_ptr<LocalTableFunctionState> FirestoreScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                           GlobalTableFunctionState *global_state) {
	auto local_state = make_uniq<FirestoreScanLocalState>();

	auto &gstate = global_state->Cast<FirestoreScanGlobalState>();
	if (!gstate.key_range_partitions.empty()) {
		// Parallel scan: each thread needs its own HTTP client, since the
		// underlying connection is not shareable, and its own paging policy so
		// one heavy range does not shrink every other thread's pages.
		auto &bind_data = input.bind_data->Cast<FirestoreScanBindData>();
		local_state->client = make_uniq<FirestoreClient>(bind_data.credentials, context.client);
		local_state->page_policy = gstate.page_policy;
	}
	return std::move(local_state);
}

// Per-chunk VARIANT accumulation.
//
// A VARIANT vector is built from a whole chunk at once (FirestoreVariantsToVector)
// rather than cell by cell, so values are collected here and converted when the
// chunk is complete.
struct VariantChunkBuffer {
	explicit VariantChunkBuffer(DataChunk &output)
	    : is_variant_col(output.ColumnCount(), false), values(output.ColumnCount()) {
		for (idx_t out_col = 0; out_col < output.ColumnCount(); out_col++) {
			if (output.data[out_col].GetType().id() == LogicalTypeId::VARIANT) {
				is_variant_col[out_col] = true;
				any = true;
			}
		}
	}

	void Finish(DataChunk &output, idx_t count) {
		if (!any) {
			return;
		}
		for (idx_t out_col = 0; out_col < is_variant_col.size(); out_col++) {
			if (is_variant_col[out_col]) {
				D_ASSERT(values[out_col].size() == count);
				FirestoreVariantsToVector(values[out_col], output.data[out_col]);
			}
		}
	}

	std::vector<bool> is_variant_col;
	// Inner container must be duckdb::vector -- that is what FirestoreVariantsToVector takes.
	std::vector<duckdb::vector<FirestoreVariant>> values;
	bool any = false;
};

// Warn once per distinct field about data the schema does not cover.
//
// Inference only looks at the first schema_sample_size documents, so a field
// introduced later would otherwise vanish from every result with no indication
// at all. `guard` is non-null when several threads share the reported set.
static void ReportUnmappedFields(const FirestoreScanBindData &bind_data, const FirestoreDocument &doc,
                                 std::set<std::string> &reported, std::mutex *guard) {
	ForEachUnmappedField(doc.fields, bind_data.sorted_known_columns, [&](const std::string &name, const json &) {
		bool first_time = false;
		if (guard != nullptr) {
			std::lock_guard<std::mutex> lock(*guard);
			first_time = reported.insert(name).second;
		} else {
			first_time = reported.insert(name).second;
		}
		if (first_time) {
			FS_LOG_WARN("Field '" + name + "' exists in collection '" + bind_data.collection +
			            "' but is not in the inferred schema, so it is omitted from results. Raise "
			            "schema_sample_size (-1 samples every document), pass an explicit columns:={...}, "
			            "or set unmapped_column:=true to capture it.");
		}
	});
}

// Write one document into row `row` of the output chunk.
static void WriteDocumentRow(const FirestoreScanBindData &bind_data, const FirestoreDocument &doc, DataChunk &output,
                             idx_t row, VariantChunkBuffer &variants) {
	for (idx_t out_col = 0; out_col < bind_data.projected_columns.size(); out_col++) {
		idx_t src_col = bind_data.projected_columns[out_col];

		if (src_col == COLUMN_IDENTIFIER_ROW_ID) {
			// __document_id column
			std::string doc_id;
			if (bind_data.is_collection_group) {
				// For collection group queries, use the full document path
				// to uniquely identify documents across different parent collections
				// doc.name is like: projects/{PROJECT}/databases/{DB}/documents/{PATH}
				// We extract just the {PATH} part
				const std::string marker = "/documents/";
				size_t pos = doc.name.find(marker);
				if (pos != std::string::npos) {
					doc_id = doc.name.substr(pos + marker.length());
				} else {
					// Fallback to full name if marker not found
					doc_id = doc.name;
				}
			} else {
				// For regular queries, use just the document ID
				doc_id = doc.document_id;
			}
			FirestoreMutableData<string_t>(output.data[out_col])[row] =
			    StringVector::AddString(output.data[out_col], doc_id);
		} else if (src_col >= bind_data.column_names.size()) {
			// __unmapped catch-all: every field the schema does not cover.
			// It sits past the end of column_names because that vector maps
			// 1:1 onto Firestore fields and this column maps onto none.
			if (variants.is_variant_col[out_col]) {
				FirestoreVariant obj(FirestoreVariantType::OBJECT);
				bool any = false;
				ForEachUnmappedField(doc.fields, bind_data.sorted_known_columns,
				                     [&](const std::string &name, const json &value) {
					                     obj.AddChild(name, FirestoreValueToVariant(value));
					                     any = true;
				                     });
				// No extra fields -> SQL NULL rather than an empty object.
				variants.values[out_col].push_back(any ? std::move(obj) : FirestoreVariant());
			} else {
				json extras = json::object();
				ForEachUnmappedField(
				    doc.fields, bind_data.sorted_known_columns,
				    [&](const std::string &name, const json &value) { extras[name] = UnwrapFirestoreValue(value); });
				if (extras.empty()) {
					FlatVector::SetNull(output.data[out_col], row, true);
				} else {
					auto str = extras.dump();
					FirestoreMutableData<string_t>(output.data[out_col])[row] =
					    StringVector::AddString(output.data[out_col], str);
				}
			}
		} else {
			// Regular field column
			const auto &col_name = bind_data.column_names[src_col];

			if (variants.is_variant_col[out_col]) {
				// Accumulate only; the VARIANT vector is built once per chunk
				// below. A default-constructed FirestoreVariant is MISSING, which
				// the conversion renders as SQL NULL.
				auto field_it = doc.fields.find(col_name);
				variants.values[out_col].push_back(field_it != doc.fields.end() ? FirestoreValueToVariant(*field_it)
				                                                                : FirestoreVariant());
			} else {
				// One lookup, not contains() plus operator[]: this runs
				// once per column per row, so the second probe is pure
				// overhead on every value the scan produces.
				auto field_it = doc.fields.find(col_name);
				if (field_it != doc.fields.end()) {
					SetDuckDBValue(output.data[out_col], row, *field_it, bind_data.column_types[src_col],
					               bind_data.map_encoding);
				} else {
					FlatVector::SetNull(output.data[out_col], row, true);
				}
			}
		}
	}
}

// Fetch until this thread has documents to emit, or has run out of work.
//
// Returns false when every key range has been claimed and this thread's own
// range is exhausted -- there is nothing left for it anywhere.
static bool EnsureLocalPage(FirestoreScanBindData &bind_data, FirestoreScanGlobalState &global_state,
                            FirestoreScanLocalState &local_state) {
	while (local_state.current_index >= local_state.documents.size()) {
		// More pages inside the range this thread already holds?
		if (local_state.has_partition && !local_state.documents.empty() && local_state.last_page_was_full) {
			const auto &last_doc = local_state.documents.back();
			json paginated_query = local_state.structured_query;
			paginated_query["startAt"] =
			    BuildStartAtCursor(local_state.structured_query, last_doc.name, last_doc.fields);
			// endAt stays as the range built it, so the cursor cannot walk
			// past this thread's slice into another's.
			const int64_t page_size = local_state.page_policy.CurrentPageSize();
			paginated_query["limit"] = page_size;

			auto response = local_state.client->RunQuery(bind_data.collection, paginated_query, false);
			local_state.last_page_was_full = static_cast<int64_t>(response.documents.size()) >= page_size;
			local_state.page_policy.ObserveResponse(static_cast<int64_t>(response.documents.size()),
			                                        response.response_bytes);
			local_state.documents = std::move(response.documents);
			local_state.current_index = 0;
			if (local_state.documents.empty()) {
				local_state.has_partition = false;
			}
			continue;
		}

		// This range is done. Claim the next one, if any is left.
		local_state.has_partition = false;
		local_state.documents.clear();
		local_state.current_index = 0;
		{
			std::lock_guard<std::mutex> lock(global_state.partition_mutex);
			if (global_state.next_partition >= global_state.key_range_partitions.size()) {
				return false;
			}
			local_state.partition = global_state.key_range_partitions[global_state.next_partition++];
		}
		local_state.has_partition = true;

		const int64_t page_size = local_state.page_policy.CurrentPageSize();
		local_state.structured_query =
		    BuildKeyRangeStructuredQuery(global_state.collection_id, global_state.document_path_prefix,
		                                 local_state.partition, page_size, global_state.projection);

		auto response = local_state.client->RunQuery(bind_data.collection, local_state.structured_query, false);
		local_state.last_page_was_full = static_cast<int64_t>(response.documents.size()) >= page_size;
		local_state.page_policy.ObserveResponse(static_cast<int64_t>(response.documents.size()),
		                                        response.response_bytes);
		local_state.documents = std::move(response.documents);
		local_state.current_index = 0;
	}
	return true;
}

// One chunk of a parallel scan, read from this thread's own key range.
static void ScanKeyRange(FirestoreScanBindData &bind_data, FirestoreScanGlobalState &global_state,
                         FirestoreScanLocalState &local_state, DataChunk &output) {
	if (!EnsureLocalPage(bind_data, global_state, local_state)) {
		FirestoreSetCardinality(output, 0);
		return;
	}

	VariantChunkBuffer variants(output);
	idx_t count = 0;
	while (count < STANDARD_VECTOR_SIZE && local_state.current_index < local_state.documents.size()) {
		const auto &doc = local_state.documents[local_state.current_index];
		// The reported set is shared, so the warning is emitted once per
		// distinct field for the scan as a whole rather than once per thread.
		ReportUnmappedFields(bind_data, doc, global_state.reported_unmapped, &global_state.unmapped_mutex);
		WriteDocumentRow(bind_data, doc, output, count, variants);
		count++;
		local_state.current_index++;
	}

	variants.Finish(output, count);
	FirestoreSetCardinality(output, count);
}

void FirestoreScanFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->CastNoConst<FirestoreScanBindData>();
	auto &global_state = data.global_state->Cast<FirestoreScanGlobalState>();
	bool is_document_path_mode = global_state.is_document_path;

	// A parallel scan is driven entirely from thread-local state: this
	// thread's key range, its own page, and its own client.
	if (!global_state.key_range_partitions.empty()) {
		ScanKeyRange(bind_data, global_state, data.local_state->Cast<FirestoreScanLocalState>(), output);
		return;
	}

	if (global_state.finished) {
		FirestoreSetCardinality(output, 0);
		return;
	}

	// The scan was answered by a count: emit that many rows and no values.
	// Nothing downstream can read a column, because none was projected.
	if (global_state.counted_rows_remaining.has_value()) {
		const int64_t remaining = global_state.counted_rows_remaining.value();
		const auto emitted = MinValue<idx_t>(STANDARD_VECTOR_SIZE, static_cast<idx_t>(remaining));
		// Only DuckDB's row marker can be present here, and its values are
		// never read. Say NULL explicitly rather than leave whatever the
		// vector happened to hold.
		for (idx_t out_col = 0; out_col < output.ColumnCount(); out_col++) {
			output.data[out_col].SetVectorType(VectorType::CONSTANT_VECTOR);
			ConstantVector::SetNull(output.data[out_col], true);
		}
		global_state.counted_rows_remaining = remaining - static_cast<int64_t>(emitted);
		global_state.rows_emitted += emitted;
		if (global_state.counted_rows_remaining.value() <= 0) {
			global_state.finished = true;
		}
		FirestoreSetCardinality(output, emitted);
		return;
	}

	if (is_document_path_mode) {
		FS_LOG_DEBUG("[SCAN-DOCPATH] available=" + std::to_string(global_state.docpath_ids.size()) +
		             " current_index=" + std::to_string(global_state.current_index));
		idx_t available = global_state.docpath_ids.size();
		if (global_state.current_index >= available) {
			global_state.finished = true;
			FirestoreSetCardinality(output, 0);
			return;
		}

		idx_t count = 0;
		idx_t max_count = std::min<idx_t>(STANDARD_VECTOR_SIZE, available - global_state.current_index);
		auto out_data = FirestoreMutableData<string_t>(output.data[0]);

		while (count < max_count) {
			const auto &doc_id = global_state.docpath_ids[global_state.current_index++];
			out_data[count++] = StringVector::AddString(output.data[0], doc_id);
		}

		if (global_state.current_index >= available) {
			global_state.finished = true;
		}
		FirestoreSetCardinality(output, count);
		return;
	}

	idx_t count = 0;
	idx_t max_count = STANDARD_VECTOR_SIZE;

	// Apply effective limit (named param takes precedence over SQL-pushed limit).
	// Skip when DuckDB will filter client-side: the scan emits rows before DuckDB's FILTER
	// node, so cutting off here would drop rows that might match the WHERE clause.
	// This happens when: (a) pushdown was attempted but failed at runtime, or
	// (b) candidate filters exist but none were pushed (e.g. collection group without indexes).
	auto effective_limit = bind_data.limit;
	if (!effective_limit.has_value() && !is_document_path_mode) {
		effective_limit = bind_data.sql_pushed_limit;
	}
	bool has_unpushed_filters =
	    !bind_data.candidate_pushdown_filters.empty() && !global_state.pushdown_result.has_pushdown();
	if (effective_limit.has_value() && !global_state.pushdown_failed && !has_unpushed_filters) {
		idx_t total_returned = global_state.rows_emitted;
		if (total_returned >= static_cast<idx_t>(effective_limit.value())) {
			global_state.finished = true;
			FirestoreSetCardinality(output, 0);
			return;
		}
		max_count = std::min(max_count, static_cast<idx_t>(effective_limit.value()) - total_returned);
	}

	VariantChunkBuffer variants(output);

	while (count < max_count) {
		// Check if we need to fetch more documents
		if (global_state.current_index >= global_state.documents.size()) {
			if (global_state.uses_run_query) {
				// Cursor-based pagination for :runQuery
				// If the last page wasn't full, we've reached the end - no need to fetch more
				if (!global_state.last_page_was_full || global_state.documents.empty()) {
					break;
				}

				const auto &last_doc = global_state.documents.back();
				json paginated_query = global_state.structured_query;
				paginated_query["startAt"] =
				    BuildStartAtCursor(global_state.structured_query, last_doc.name, last_doc.fields);
				// The policy may have shrunk the page size since the query was
				// built, so re-read it rather than reusing the stored limit.
				const int64_t page_size = global_state.page_policy.CurrentPageSize();
				paginated_query["limit"] = page_size;

				auto response =
				    global_state.client->RunQuery(bind_data.collection, paginated_query, bind_data.is_collection_group);

				// Compare against the size this request actually asked for: a
				// later shrink would otherwise make a full page look short.
				global_state.query_page_size = page_size;
				global_state.last_page_was_full = (static_cast<int64_t>(response.documents.size()) >= page_size);
				ObservePageWeight(global_state, response, bind_data.collection);

				if (response.documents.empty()) {
					break;
				}

				global_state.documents = std::move(response.documents);
				global_state.current_index = 0;
			} else {
				// Page token-based pagination for ListDocuments
				if (global_state.next_page_token.empty()) {
					break;
				}

				FirestoreQuery query;
				query.show_missing = bind_data.show_missing;
				query.page_token = global_state.next_page_token;
				query.page_size = global_state.page_policy.CurrentPageSize();
				query.projection = global_state.projection;
				bool can_order_named =
				    !bind_data.parsed_order_by.empty() && CanOrderByOnServer(bind_data.parsed_order_by, bind_data);
				if (can_order_named) {
					query.order_by = FormatOrderByForREST(bind_data.parsed_order_by);
				}

				auto response = global_state.client->ListDocuments(bind_data.collection, query);
				global_state.query_page_size = query.page_size;
				ObservePageWeight(global_state, response, bind_data.collection);

				if (response.documents.empty()) {
					break;
				}

				global_state.documents = std::move(response.documents);
				global_state.next_page_token = response.next_page_token;
				global_state.current_index = 0;
			}
		}

		auto &doc = global_state.documents[global_state.current_index];

		ReportUnmappedFields(bind_data, doc, global_state.reported_unmapped, nullptr);
		WriteDocumentRow(bind_data, doc, output, count, variants);

		count++;
		global_state.current_index++;
		global_state.rows_emitted++;
	}

	variants.Finish(output, count);

	if (count == 0) {
		global_state.finished = true;
	} else if (global_state.current_index >= global_state.documents.size()) {
		if (global_state.uses_run_query) {
			// For runQuery, we know we're done when a fetch returns fewer docs than the limit
			// The next pagination attempt in the loop above will confirm with an empty response
			// Don't mark finished yet - let the next iteration's fetch determine it
		} else if (global_state.next_page_token.empty()) {
			global_state.finished = true;
		}
	}

	FirestoreSetCardinality(output, count);
}

} // namespace duckdb
