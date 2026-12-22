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

using oploghack::OplogKeyVersion;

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

// Migration fatal startup assertions (fail-closed on catalog/metadata disagreement; all
// four go through msgasserted so the message reaches the log and tests can assert -- review
// M3: fassertFailed is std::abort() with no message):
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
            // refused (39993) -- including a marker-less table, which this module never
            // creates (review M1: invariantOK(StatusWith) does not exist in this tree, so
            // the check is explicit).
            if (!version.isOK()) {
                msgasserted(39993,
                            str::stream() << "refusing to start: table " << kStagingUri
                                          << " carries no valid " << kMarkerField);
            }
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
        // (kv_catalog.cpp:370-372). The feature-tracker document is skipped by the same
        // check: it deliberately carries a null "ns" (kv_catalog.cpp:290-291, to keep
        // versions that call obj["ns"].String() from starting), which fails the String
        // type test below.
        if (entry["ns"].type() != mongo::String || entry["ident"].type() != mongo::String) {
            continue;
        }
        const StringData ns = entry["ns"].String();
        const StringData ident = entry["ident"].String();
        if (ns == kOplogNs) {
            out.oplogPresent = true;
            out.oplogIdent = ident.toString();
            // Secondary indexes on the oplog live in the collection's OWN catalog entry,
            // as the top-level "idxIdent" sub-object ({<indexName>: <ident>}; written by
            // KVCatalog::putMetaData, kv_catalog.cpp:495-513, read by getIndexIdent
            // :445-446). Entries created by newCollection carry no idxIdent field
            // (kv_catalog.cpp:406-411), and the KVCatalog never writes separate catalog
            // rows for indexes -- no "ns" beyond collection-level namespaces ever exists
            // (review C1: the previous local.oplog.rs.<idx> prefix scan was dead code).
            // Index entries embed the v1 RecordIds, which all become stale after a key
            // re-encode.
            const BSONElement idxIdent = entry["idxIdent"];
            out.oplogHasUserIndexes = idxIdent.isABSONObj() && !idxIdent.Obj().isEmpty();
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

// Aborts a copy in progress: closes both cursors, drops the staging table and soft-refuses.
// Shared by the two undecodable-key paths (negative raw key, review N1; failed re-encode,
// review m1) -- the module contract is that an undecodable key never reaches
// oplogKeyToOptime's invariant, so a bad table soft-refuses instead of crash-looping
// through S1.
void abortCopy(WT_SESSION* session,
               WT_CURSOR* finalCursor,
               WT_CURSOR* stagingCursor,
               const std::string& finalUri,
               const std::string& reason) {
    invariantWTOK(stagingCursor->close(stagingCursor));
    invariantWTOK(finalCursor->close(finalCursor));
    dropStagingTable(session);
    softRefuse(finalUri, reason);
}

// S0/S1 executor: guards, staging create, re-encoding copy, durability barrier, drop,
// rename. Every crash window maps back onto the state machine (W1-W3 -> S1, W4 -> S2).
// Returns true when the table is encoding v2; false when it soft-refused and the v1
// table keeps serving.
bool runMigration(WT_SESSION* session,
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
            return false;
        }
    }

    // Guard 2: user indexes on the oplog would embed stale v1 RecordIds after the
    // re-encode. autoIndexId is NO for the oplog (oplog.cpp:642), so any hit here is a
    // user-created index.
    if (catalog.oplogHasUserIndexes) {
        softRefuse(finalTable.uri,
                   "the oplog has user-created secondary indexes; drop them to allow migration");
        return false;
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
            abortCopy(session,
                      finalCursor,
                      stagingCursor,
                      finalTable.uri,
                      "undecodable (negative) record key");
            return false;
        }
        const Timestamp optime =
            oploghack::oplogKeyToOptime(RecordId(rawKey), OplogKeyVersion::kV1);
        auto newKey = oploghack::keyForOptime(optime, OplogKeyVersion::kV2);
        // v1 entries carry secs < 2^31 and inc <= INT32_MAX, so a failure is unreachable
        // in practice -- but the module's contract is that an undecodable key soft-refuses
        // rather than crash-loops, and keyForOptime reports BadValue on out-of-range
        // fields (e.g. inc > INT32_MAX). Same cleanup as the negative-key path (review
        // m1; review M1: invariantOK(StatusWith) does not exist in this tree).
        if (!newKey.isOK()) {
            severe() << "oplog key v2 migration aborted on " << finalTable.uri
                     << ": key re-encode failed: " << newKey.getStatus().reason();
            abortCopy(session,
                      finalCursor,
                      stagingCursor,
                      finalTable.uri,
                      str::stream() << "undecodable record key: "
                                    << newKey.getStatus().reason());
            return false;
        }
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

    // Durability barrier: checkpoint the connection. This is the load-bearing wall of the
    // state machine: the final table is only dropped after the staging copy is fully
    // durable, so the post-drop crash state (S2) always holds a complete copy and the
    // rename can never lose data.
    //
    // A checkpoint -- not log_flush -- is load-bearing for two reasons (reviews C2/C3,
    // both verified against the in-tree WT 3.1.1 sources):
    // - Bulk-cursor inserts never enter the journal. WT's bulk path writes pages through
    //   the reconciliation block manager (__wt_bulk_insert_row -> __rec_split* ->
    //   __wt_bt_write) and emits no log records at all (zero __wt_txn_log_op hits in
    //   rec_write.c / bt_io.c / cur_bulk.c; normal row inserts emit them at
    //   row_modify.c:209). A log_flush would sync only the logged DDL records and leave
    //   the copied data recoverable from nothing: a W4 crash would then replay an empty
    //   staging table into S2 and rename an empty production oplog into place.
    // - With storage.journal.enabled=false, log_flush fails with EINVAL (WT rejects it
    //   when logging is disabled, session_api.c), turning the one-shot upgrade into a
    //   crash loop on every startup.
    // The checkpoint covers both shapes; the precedent is
    // wiredtiger_session_cache.cpp:293. The staging leaf pages were already written to
    // disk by the bulk load, so the checkpoint mainly publishes them in the file's
    // metadata and is cheap relative to the copy.
    invariantWTOK(session->checkpoint(session, nullptr));

    invariantWTOK(session->drop(session, finalTable.uri.c_str(), "remove_files=true"));
    invariantWTOK(
        session->rename(session, kStagingUri.c_str(), finalTable.uri.c_str(), nullptr));

    // Persist the swap's metadata immediately. On a journal-disabled engine the drop and
    // rename above only reach disk at the next checkpoint; a crash before it would roll
    // the metadata back to "final exists" while its .wt file was already deleted -- an
    // open_cursor ENOENT crash loop (review C3). Only metadata is dirty here, so this is
    // nearly free.
    invariantWTOK(session->checkpoint(session, nullptr));

    log() << "migrated oplog table " << finalTable.uri << " to oplog key encoding v2 ("
          << numRecords << " records)";
    return true;
}

}  // namespace

OplogKeyVersion migrateOplogKeyVersions(WT_CONNECTION* conn, const std::string& dbpath) {
    WiredTigerSession session(conn);
    WT_SESSION* wtSession = session.getSession();

    const CatalogScanResult catalog = scanCatalog(wtSession);
    const MetadataScanResult markers = scanMarkers(wtSession);

    if (!catalog.catalogTableFound) {
        if (markers.finals.empty() && !markers.stagingExists) {
            // Fresh deployment: nothing to migrate.
            return OplogKeyVersion::kV1;
        }
        // Oplog tables without a catalog is a foreign or corrupted dbpath.
        msgasserted(39990,
                    str::stream() << "refusing to start: oplog marker tables exist but no "
                                  << kCatalogUri << " catalog table was found");
    }

    if (!catalog.oplogPresent) {
        if (markers.finals.empty() && !markers.stagingExists) {
            return OplogKeyVersion::kV1;  // no oplog anywhere: nothing to do
        }
        // Marker tables without a catalog entry are orphaned (e.g. leftovers of a dropped
        // deployment). Not ours to fix -- leave them untouched.
        log() << "oplog key v2 migration skipped: found oplog marker tables but no oplog"
              << " catalog entry; leaving them untouched";
        return OplogKeyVersion::kV1;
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
                msgasserted(39993,
                            str::stream() << "refusing to start: staging table " << kStagingUri
                                          << " carries " << kMarkerField << '='
                                          << markers.stagingVersion
                                          << " instead of the current version "
                                          << static_cast<int>(OplogKeyVersion::kV2));
            }
            log() << "completing interrupted oplog key v2 migration of " << finalUri
                  << " (rename)";
            invariantWTOK(
                wtSession->rename(wtSession, kStagingUri.c_str(), finalUri.c_str(), nullptr));
            // Same post-rename persistence as runMigration (review C3): on a
            // journal-disabled engine the rename metadata must reach disk now, or a crash
            // rolls it back onto a missing .wt file.
            invariantWTOK(wtSession->checkpoint(wtSession, nullptr));
            log() << "completed interrupted oplog key v2 migration of " << finalUri;
            return OplogKeyVersion::kV2;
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
        msgasserted(39993,
                    str::stream() << "refusing to start: staging table " << kStagingUri
                                  << " carries " << kMarkerField << '='
                                  << markers.stagingVersion
                                  << " instead of the current version "
                                  << static_cast<int>(OplogKeyVersion::kV2));
    }

    if (finalTable->version == static_cast<int>(OplogKeyVersion::kV2)) {
        // S3: already migrated. Drop a leftover staging table if one survived.
        if (markers.stagingExists) {
            dropStagingTable(wtSession);
        }
        return OplogKeyVersion::kV2;
    }

    // S0/S1: v1 table, migrate it.
    invariant(finalTable->version == static_cast<int>(OplogKeyVersion::kV1));
    return runMigration(wtSession, *finalTable, dbpath, catalog) ? OplogKeyVersion::kV2
                                                                 : OplogKeyVersion::kV1;
}

}  // namespace mongo
