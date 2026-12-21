/**
 *    Copyright (C) 2018 MongoDB Inc.
 *
 *    This program is free software: you can redistribute it and/or  modify
 *    it under the terms of the GNU Affero General Public License, version 3,
 *    as published by the Free Software Foundation.
 *
 *    This program is distributed in the hope that it will be useful,
 *    but WITHOUT ANY WARRANTY; without even the implied warranty of
 *    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *    GNU Affero General Public License for more details.
 *
 *    You should have received a copy of the GNU Affero General Public License
 *    along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *    As a special exception, the copyright holders give permission to link the
 *    code of portions of this program with the OpenSSL library under certain
 *    conditions as described in each individual source file and distribute
 *    linked combinations including the program with the OpenSSL library. You
 *    must comply with the GNU Affero General Public License in all respects
 *    for all of the code used other than as permitted herein. If you modify file(s)
 *    with this exception, you may extend this exception to your version of the
 *    file(s), but you are not obligated to do so. If you do not wish to do so,
 *    delete this exception statement from your version. If you delete this
 *    exception statement from all source files in the program, then also delete
 *    it in the license file.
 */

#define MONGO_LOG_DEFAULT_COMPONENT ::mongo::logger::LogComponent::kStorage

#include "mongo/db/storage/wiredtiger/wiredtiger_oplog_migration.h"

#include <boost/filesystem.hpp>

#include <cctype>
#include <cerrno>
#include <string>
#include <vector>

#include "mongo/base/error_codes.h"
#include "mongo/base/parse_number.h"
#include "mongo/base/status.h"
#include "mongo/base/string_data.h"
#include "mongo/bson/bsonobj.h"
#include "mongo/bson/timestamp.h"
#include "mongo/db/record_id.h"
#include "mongo/db/storage/oplog_hack.h"
#include "mongo/db/storage/wiredtiger/wiredtiger_session_cache.h"
#include "mongo/db/storage/wiredtiger/wiredtiger_util.h"
#include "mongo/platform/basic.h"
#include "mongo/util/assert_util.h"
#include "mongo/util/file.h"
#include "mongo/util/log.h"
#include "mongo/util/mongoutils/str.h"

namespace mongo {

namespace {

// Deterministic staging URI. It lives outside the KVCatalog ident space
// ("<kind>-<n>-<rand>", kv_catalog.cpp:341-351), is never inserted into the catalog, and is
// recognized by exact URI match during state detection.
const std::string kStagingUri = "table:oplog_migration_v2_staging";
const char kMarkerField[] = "oplogKeyExtractionVersion";

// The KVCatalog record store. Its ns->ident entries are stable {"ns": ..., "ident": ...}
// BSON documents (kv_catalog.cpp:370-372), so the migration can read the catalog raw before
// the KVCatalog itself is initialized.
const char kCatalogUri[] = "table:_mdb_catalog";
const StringData kOplogNs = "local.oplog.rs"_sd;
const StringData kOplogIndexNsPrefix = "local.oplog.rs."_sd;

// Migration fasserts (fail-closed on catalog/metadata disagreement):
// 39990 - oplog marker tables exist but the catalog table is absent
// 39991 - marker tables exist other than the catalog's oplog ident (listed by URI)
// 39992 - the catalog's oplog ident has no marker table, or carries an unknown version
// 39993 - the staging table exists with an unexpected marker version (foreign table)

// One table found by the marker scan.
struct MarkerTable {
    std::string uri;        // "table:<ident>"
    int version = 0;        // parsed oplogKeyExtractionVersion
    std::string rawConfig;  // the table's raw WiredTiger metadata config string
};

struct MetadataScanResult {
    std::vector<MarkerTable> finals;  // marker tables other than the staging table
    bool stagingExists = false;
    int stagingVersion = 0;
};

struct CatalogScanResult {
    bool catalogTableFound = false;
    bool oplogPresent = false;
    std::string oplogIdent;
    bool oplogHasUserIndexes = false;
};

StatusWith<int> parseMarkerVersion(const std::string& config) {
    const std::string needle = str::stream() << kMarkerField << '=';
    const size_t pos = config.find(needle);
    if (pos == std::string::npos) {
        return Status(ErrorCodes::BadValue,
                      str::stream() << "table metadata is missing " << needle);
    }
    const std::string rest = config.substr(pos + needle.size());
    size_t digits = 0;
    while (digits < rest.size() && std::isdigit(static_cast<unsigned char>(rest[digits]))) {
        ++digits;
    }
    if (digits == 0) {
        return Status(ErrorCodes::BadValue,
                      str::stream() << kMarkerField << " has no numeric value");
    }
    int version = 0;
    Status parseStatus = parseNumberFromString(StringData(rest.data(), digits), &version);
    if (!parseStatus.isOK()) {
        return parseStatus;
    }
    return version;
}

MetadataScanResult scanMarkers(WT_SESSION* session) {
    MetadataScanResult out;
    WT_CURSOR* cursor = nullptr;
    invariantWTOK(session->open_cursor(session, "metadata:", nullptr, nullptr, &cursor));
    int ret = 0;
    while ((ret = cursor->next(cursor)) == 0) {
        const char* uri = nullptr;
        const char* config = nullptr;
        invariantWTOK(cursor->get_key(cursor, &uri));
        invariantWTOK(cursor->get_value(cursor, &config));
        const StringData uriSd(uri);
        if (!uriSd.startsWith("table:")) {
            continue;
        }
        auto version = parseMarkerVersion(config);
        if (uriSd == StringData(kStagingUri)) {
            // The staging table is only ever created by this module, always with the
            // current (v2) version. Anything else under that exact name is foreign and
            // rejected by the caller (39993).
            invariantOK(version);
            out.stagingExists = true;
            out.stagingVersion = version.getValue();
            continue;
        }
        if (!version.isOK()) {
            continue;  // not an oplog table
        }
        out.finals.push_back(MarkerTable{uriSd.toString(), version.getValue(), config});
    }
    invariant(ret == WT_NOTFOUND);
    invariantWTOK(cursor->close(cursor));
    return out;
}

CatalogScanResult scanCatalog(WT_SESSION* session) {
    CatalogScanResult out;
    WT_CURSOR* cursor = nullptr;
    int ret = session->open_cursor(session, kCatalogUri, nullptr, nullptr, &cursor);
    if (ret == WT_NOTFOUND || ret == ENOENT) {
        return out;  // no catalog table: fresh deployment
    }
    invariantWTOK(ret);
    ret = 0;
    while ((ret = cursor->next(cursor)) == 0) {
        WT_ITEM value;
        invariantWTOK(cursor->get_value(cursor, &value));
        BSONObj entry(reinterpret_cast<const char*>(value.data));
        // Entries are written by the KVCatalog as {"ns": <string>, "ident": <string>}
        // (kv_catalog.cpp:370-372). The feature-tracker document carries neither field
        // and is skipped here.
        if (entry["ns"].type() != mongo::String || entry["ident"].type() != mongo::String) {
            continue;
        }
        const StringData ns = entry["ns"].String();
        const StringData ident = entry["ident"].String();
        if (ns == kOplogNs) {
            out.oplogPresent = true;
            out.oplogIdent = ident.toString();
        } else if (ns.startsWith(kOplogIndexNsPrefix)) {
            // A user-created secondary index on the oplog. Index entries embed the v1
            // RecordIds, which all become stale after a key re-encode.
            out.oplogHasUserIndexes = true;
        }
    }
    invariant(ret == WT_NOTFOUND);
    invariantWTOK(cursor->close(cursor));
    out.catalogTableFound = true;
    return out;
}

// Physical size of a table's .wt file. directoryPerDB idents carry the escaped database
// name as a leading path component (kv_catalog.cpp:341-351). Stat failures are not fatal:
// the precheck is a guard, not a guarantee.
long long tableFileSize(const std::string& dbpath, StringData ident) {
    try {
        boost::filesystem::path path(dbpath);
        const size_t slash = ident.find('/');
        if (slash != std::string::npos) {
            path /= ident.substr(0, slash).toString();
            path /= ident.substr(slash + 1).toString() + ".wt";
        } else {
            path /= ident.toString() + ".wt";
        }
        if (boost::filesystem::exists(path)) {
            return static_cast<long long>(boost::filesystem::file_size(path));
        }
    } catch (const std::exception&) {
    }
    return 0;
}

void softRefuse(const std::string& finalUri, const std::string& reason) {
    // Soft refusal leaves the v1 table serving exactly as it did before this binary; the
    // migration retries on the next startup (built-in upgrade migration, no operator
    // action required beyond resolving the reported condition).
    severe() << "oplog key v2 migration refused on " << finalUri << ": " << reason
             << "; the v1 oplog table keeps serving and migration will retry on next startup";
}

// Drops a staging table. Callers must have verified the marker version (39993 otherwise).
void dropStagingTable(WT_SESSION* session) {
    invariantWTOK(session->drop(session, kStagingUri.c_str(), "remove_files=true"));
}

// S0/S1 executor: guards, staging create, re-encoding copy, durability barrier, drop,
// rename. Every crash window maps back onto the state machine (W1-W3 -> S1, W4 -> S2).
void runMigration(WT_SESSION* session,
                  const MarkerTable& finalTable,
                  const std::string& dbpath,
                  const CatalogScanResult& catalog) {
    // Guard 1: disk space. The staging copy plus its journal growth (the staging table
    // keeps the final table's logged configuration) roughly doubles the table's footprint;
    // the third measure is headroom.
    const long long fileSize = tableFileSize(dbpath, StringData(finalTable.uri).substr(6));
    if (fileSize > 0) {
        const long long freeBytes = File::freeSpace(dbpath);
        if (freeBytes >= 0 && freeBytes < 3 * fileSize) {
            softRefuse(finalTable.uri,
                       str::stream() << "insufficient disk space (have " << freeBytes
                                     << " bytes free, need at least " << 3 * fileSize << ")");
            return;
        }
    }

    // Guard 2: user indexes on the oplog would embed stale v1 RecordIds after the
    // re-encode. autoIndexId is NO for the oplog (oplog.cpp:642), so any hit here is a
    // user-created index.
    if (catalog.oplogHasUserIndexes) {
        softRefuse(finalTable.uri,
                   "the oplog has user-created secondary indexes; drop them to allow migration");
        return;
    }

    // S1: a previous attempt crashed before the drop (W1-W3). Its staging table is partial
    // or barrier-unconfirmed; either way the copy restarts from scratch.
    dropStagingTable(session);

    // The staging table inherits the final table's raw config verbatim and changes only
    // the marker version. WT rename moves the config string to the new URI as-is, so this
    // is what makes the migrated table identical to the original apart from the encoding
    // (AC-M5). In particular the journaling configuration must NOT be altered: the final
    // oplog table is always created with log=(enabled=true) (useTableLogging returns true
    // for the oplog on every path), and a staged log=(enabled=false) would survive the
    // rename into the production oplog and regress its durability.
    std::string stagingConfig = finalTable.rawConfig;
    const std::string oldAssignment =
        str::stream() << kMarkerField << '=' << finalTable.version;
    const std::string newAssignment = str::stream()
        << kMarkerField << '=' << static_cast<int>(oploghack::kCurrentOplogKeyVersion);
    const size_t pos = stagingConfig.find(oldAssignment);
    invariant(pos != std::string::npos);
    stagingConfig.replace(pos, oldAssignment.size(), newAssignment);
    invariant(stagingConfig.find(oldAssignment) == std::string::npos);
    invariantWTOK(session->create(session, kStagingUri.c_str(), stagingConfig.c_str()));

    // Copy every entry, re-encoding its key. Existing v1 entries all hold secs < 2^31, so
    // their keys are positive and the signed key order equals the optime order -- a bulk
    // cursor on the staging table is valid.
    WT_CURSOR* finalCursor = nullptr;
    WT_CURSOR* stagingCursor = nullptr;
    invariantWTOK(
        session->open_cursor(session, finalTable.uri.c_str(), nullptr, nullptr, &finalCursor));
    invariantWTOK(
        session->open_cursor(session, kStagingUri.c_str(), nullptr, "bulk=true", &stagingCursor));

    long long numRecords = 0;
    int ret = 0;
    while ((ret = finalCursor->next(finalCursor)) == 0) {
        int64_t rawKey = 0;
        invariantWTOK(finalCursor->get_key(finalCursor, &rawKey));
        if (rawKey < 0) {
            // oplogKeyToOptime() invariants on a negative repr -- decoding here would turn
            // the failed migration into a crash loop (the S1 staging drop happens too
            // late to matter). Refuse instead and leave the table serving as v1.
            severe() << "oplog key v2 migration aborted on " << finalTable.uri
                     << ": found negative record key " << rawKey;
            invariantWTOK(stagingCursor->close(stagingCursor));
            invariantWTOK(finalCursor->close(finalCursor));
            dropStagingTable(session);
            softRefuse(finalTable.uri, "undecodable (negative) record key");
            return;
        }
        const Timestamp optime =
            oploghack::oplogKeyToOptime(RecordId(rawKey), OplogKeyVersion::kV1);
        auto newKey = oploghack::keyForOptime(optime, OplogKeyVersion::kV2);
        // v1 entries carry secs < 2^31 and inc <= INT32_MAX; the v2 encoding accepts both.
        invariantOK(newKey);
        WT_ITEM value;
        invariantWTOK(finalCursor->get_value(finalCursor, &value));
        // Cross-check the re-encoded key against the document's own ts field.
        dassert(oploghack::extractKey(reinterpret_cast<const char*>(value.data),
                                      static_cast<int>(value.size),
                                      OplogKeyVersion::kV2)
                    .getValue() == newKey.getValue());
        stagingCursor->set_key(stagingCursor, newKey.getValue().repr());
        stagingCursor->set_value(stagingCursor, &value);
        invariantWTOK(stagingCursor->insert(stagingCursor));
        ++numRecords;
    }
    invariant(ret == WT_NOTFOUND);
    invariantWTOK(stagingCursor->close(stagingCursor));
    invariantWTOK(finalCursor->close(finalCursor));

    // Durability barrier: sync the journal so every auto-committed insert above is durable.
    // This is the load-bearing wall of the state machine: the final table is only dropped
    // after the staging copy is fully durable, so the post-drop crash state (S2) always
    // holds a complete copy and the rename below can never lose data.
    invariantWTOK(session->log_flush(session, "sync=on"));

    invariantWTOK(session->drop(session, finalTable.uri.c_str(), "remove_files=true"));
    invariantWTOK(
        session->rename(session, kStagingUri.c_str(), finalTable.uri.c_str(), nullptr));

    log() << "migrated oplog table " << finalTable.uri << " to oplog key encoding v2 ("
          << numRecords << " records)";
}

}  // namespace

void migrateOplogKeyVersions(WT_CONNECTION* conn, const std::string& dbpath) {
    WiredTigerSession session(conn);
    WT_SESSION* wtSession = session.getSession();

    const CatalogScanResult catalog = scanCatalog(wtSession);
    const MetadataScanResult markers = scanMarkers(wtSession);

    if (!catalog.catalogTableFound) {
        if (markers.finals.empty() && !markers.stagingExists) {
            // Fresh deployment: nothing to migrate.
            return;
        }
        // Oplog tables without a catalog is a foreign or corrupted dbpath.
        fassertFailed(39990);
    }

    if (!catalog.oplogPresent) {
        if (markers.finals.empty() && !markers.stagingExists) {
            return;  // no oplog anywhere: nothing to do
        }
        // Marker tables without a catalog entry are orphaned (e.g. leftovers of a dropped
        // deployment). Not ours to fix -- leave them untouched.
        log() << "oplog key v2 migration skipped: found oplog marker tables but no oplog"
              << " catalog entry; leaving them untouched";
        return;
    }

    const std::string finalUri = str::stream() << "table:" << catalog.oplogIdent;

    // Exactly one final marker table may exist and it must be the catalog's oplog ident.
    // A legacy local.oplog.$main table carries the marker field too and shows up here.
    for (const auto& table : markers.finals) {
        if (table.uri == finalUri) {
            continue;
        }
        std::string markerUriList;
        for (const auto& entry : markers.finals) {
            if (!markerUriList.empty()) {
                markerUriList += ", ";
            }
            markerUriList += entry.uri;
        }
        msgasserted(39991,
                    str::stream() << "refusing to start: found oplog marker tables other than "
                                  << finalUri << "; marker tables: [" << markerUriList << "]");
    }

    const MarkerTable* finalTable = nullptr;
    for (const auto& table : markers.finals) {
        if (table.uri == finalUri) {
            finalTable = &table;
            break;
        }
    }

    if (!finalTable) {
        if (markers.stagingExists) {
            // S2: the drop of the final table committed but the rename did not run. The
            // staging copy was fully durable before the drop ever executed, so completing
            // the rename restores the complete table.
            if (markers.stagingVersion != static_cast<int>(OplogKeyVersion::kV2)) {
                fassertFailed(39993);
            }
            log() << "completing interrupted oplog key v2 migration of " << finalUri
                  << " (rename)";
            invariantWTOK(
                wtSession->rename(wtSession, kStagingUri.c_str(), finalUri.c_str(), nullptr));
            log() << "completed interrupted oplog key v2 migration of " << finalUri;
            return;
        }
        // X: the catalog references an oplog ident that carries no marker table at all.
        msgasserted(39992,
                    str::stream() << "refusing to start: catalog ident " << catalog.oplogIdent
                                  << " (the oplog) has no " << kMarkerField
                                  << " in its WiredTiger metadata");
    }

    if (finalTable->version != static_cast<int>(OplogKeyVersion::kV1) &&
        finalTable->version != static_cast<int>(OplogKeyVersion::kV2)) {
        msgasserted(39992,
                    str::stream() << "refusing to start: unknown " << kMarkerField << ' '
                                  << finalTable->version << " on " << finalUri);
    }

    if (markers.stagingExists &&
        markers.stagingVersion != static_cast<int>(OplogKeyVersion::kV2)) {
        fassertFailed(39993);
    }

    if (finalTable->version == static_cast<int>(OplogKeyVersion::kV2)) {
        // S3: already migrated. Drop a leftover staging table if one survived.
        if (markers.stagingExists) {
            dropStagingTable(wtSession);
        }
        return;
    }

    // S0/S1: v1 table, migrate it.
    invariant(finalTable->version == static_cast<int>(OplogKeyVersion::kV1));
    runMigration(wtSession, *finalTable, dbpath, catalog);
}

}  // namespace mongo
