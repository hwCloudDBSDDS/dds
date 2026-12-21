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

#pragma once

#include <string>

#include "mongo/db/storage/oplog_hack.h"

struct __wt_conn;
typedef struct __wt_conn WT_CONNECTION;

namespace mongo {

/**
 * Upgrades persisted oplog tables from the v1 RecordId key encoding to the v2 encoding.
 *
 * Oplog tables are recognized by the "oplogKeyExtractionVersion" field of their WiredTiger
 * app_metadata. The migration creates a staging table carrying the final table's raw config
 * with only the version field changed, copies every entry while re-encoding its key, and
 * atomically swaps the tables with a drop + rename sequence. A full WiredTiger checkpoint
 * makes the staging copy durable before the final table is dropped (bulk-loaded pages do
 * not enter the journal), so a crash after the drop leaves a fully durable copy behind and
 * the rename is completed on the next startup; a second checkpoint right after the rename
 * persists the swap's metadata for journal-disabled engines.
 *
 * Detection, the state machine and the guard contracts are specified in
 * docs/features/F001-y2038-oplog-key-v2.md (slice 3).
 *
 * Must run after WiredTiger recovery completes and before any MongoDB-level collection is
 * opened (the WiredTigerKVEngine constructor satisfies both). The caller gates on writable,
 * non-ephemeral, non-repair engines.
 *
 * Fail-closed contract: KVCatalog-vs-WiredTiger metadata inconsistencies terminate startup
 * with a fatal assertion (39990-39993) -- a dbpath whose catalog disagrees with its table
 * metadata must never be opened with a guessed oplog encoding. Recoverable conditions (low
 * disk space, user indexes on the oplog, undecodable record keys) soft-refuse with a severe
 * log line and leave the v1 table serving exactly as before; the next startup retries.
 *
 * Returns the resolved key encoding of the final oplog table: kV2 when the table is (or has
 * just been migrated to) encoding v2 -- the caller surfaces this so the logical clock's
 * seconds ceiling can widen (slice 4); kV1 when there is no oplog, no catalog entry for one
 * (orphan), or the migration soft-refused and the v1 table keeps serving.
 */
oploghack::OplogKeyVersion migrateOplogKeyVersions(WT_CONNECTION* conn, const std::string& dbpath);

}  // namespace mongo
