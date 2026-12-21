/**
 *    Copyright (C) 2014 MongoDB Inc.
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
 *    must comply with the GNU Affero General Public License in all respects for
 *    all of the code used other than as permitted herein. If you modify file(s)
 *    with this exception, you may extend this exception to your version of the
 *    file(s), but you are not obligated to do so. If you do not wish to do so,
 *    delete this exception statement from your version. If you delete this
 *    exception statement from all source files in the program, then also delete
 *    it in the license file.
 */

#pragma once

#include <cstdint>

#include "mongo/base/status.h"
#include "mongo/base/status_with.h"

namespace mongo {
class BSONObj;
class RecordId;
class Timestamp;

namespace oploghack {

/**
 * Oplog RecordId key encodings.
 *
 * kV1 (upstream 4.0): repr = (secs << 32) | inc. The record store keys are signed int64, so
 * the top secs bit would collide with the sign bit; secs is therefore capped at INT32_MAX,
 * which makes 2038-01-19T03:14:07Z a hard ceiling for the v1 encoding.
 *
 * kV2: repr = (secs << 31) | (inc & 0x7FFFFFFF). Bit 63 is always clear, so keys stay
 * positive and ordered under the record store's signed int64 ordering for the full unsigned
 * secs range (ceiling 2106). inc is carried in 31 bits; LogicalClock::reserveTicks rolls the
 * seconds forward before inc can overflow.
 *
 * The encoding of an existing oplog table is persisted in the WiredTiger app_metadata field
 * "oplogKeyExtractionVersion". The two encodings order differently, so they must never be
 * mixed within one table; moving a table between encodings requires the startup migration.
 */
enum class OplogKeyVersion : int { kV1 = 1, kV2 = 2 };

/**
 * Highest seconds value encodable by kV2. Kept exactly equal to LogicalClock::kMaxUnsignedSecs so
 * the encoding is never wider than the clock that feeds it: a wider encoding would accept seconds
 * the clock refuses to mint. The two constants live in different directories (storage vs db), so
 * the static_assert pinning their equality belongs at the slice 4 wiring site, which includes
 * both headers.
 */
constexpr uint32_t kV2MaxSecs = 0xFFFFFFFEu;

/**
 * The encoding assigned to newly created oplog tables (generateCreateString) and to the
 * staging table built by the startup migration. The version policy is baked into the
 * release -- there is no server parameter (constraint 1: upgrades migrate automatically);
 * see docs/features/F001-y2038-oplog-key-v2.md, slice 3.
 */
constexpr OplogKeyVersion kCurrentOplogKeyVersion = OplogKeyVersion::kV2;

/**
 * Converts Timestamp to a RecordId in an unspecified manor that is safe to use as the key to
 * in a RecordStore.
 */
StatusWith<RecordId> keyForOptime(const Timestamp& opTime);

/**
 * Versioned form of keyForOptime().
 */
StatusWith<RecordId> keyForOptime(const Timestamp& opTime, OplogKeyVersion version);

/**
 * Inverse of keyForOptime(): decodes a RecordId that was produced by the given encoding back
 * to the Timestamp it represents. Callers must use this instead of constructing
 * Timestamp(key.repr()), which hard-codes the v1 packing.
 */
Timestamp oplogKeyToOptime(RecordId key, OplogKeyVersion version);

/**
 * Parses the "oplogKeyExtractionVersion" field of an oplog table's WiredTiger app_metadata
 * into its key encoding version.
 *
 * Fail-closed: a missing or non-numeric field raises 39998 (a persisted oplog table without a
 * readable encoding version must never be opened with a guessed encoding -- a v2 table whose
 * metadata was lost would otherwise have every key decoded with the v1 packing); an unknown
 * numeric value raises 40804.
 */
OplogKeyVersion parseOplogKeyExtractionVersion(const BSONObj& appMetadata);

/**
 * data and len must be the arguments from RecordStore::insert() on an oplog collection.
 */
StatusWith<RecordId> extractKey(const char* data, int len);

/**
 * Versioned form of extractKey().
 */
StatusWith<RecordId> extractKey(const char* data, int len, OplogKeyVersion version);

}  // namespace oploghack
}  // namespace mongo
