/**
 *    Copyright (C) 2014 MongoDB Inc.
 *
 *    This program is free software: you can redistribute it and/or  modify
 *    it under the terms of the GNU Affero General Public License, version 3,
 *    as published by the Free Software Foundation.
 *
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

#define MONGO_LOG_DEFAULT_COMPONENT ::mongo::logger::LogComponent::kStorage

#include "mongo/db/storage/oplog_hack.h"

#include <limits>

#include "mongo/bson/bson_validate.h"
#include "mongo/bson/timestamp.h"
#include "mongo/db/jsobj.h"
#include "mongo/db/record_id.h"
#include "mongo/util/assert_util.h"
#include "mongo/util/debug_util.h"
#include "mongo/util/log.h"
#include "mongo/util/str.h"

namespace mongo {
namespace oploghack {

namespace {

RecordId makeOplogKeyV2(uint32_t secs, uint32_t inc) {
    invariant(inc <= uint32_t(std::numeric_limits<int32_t>::max()));
    return RecordId(
        static_cast<int64_t>((uint64_t(secs) << 31) | uint32_t(inc & 0x7FFFFFFFu)));
}

}  // namespace

StatusWith<RecordId> keyForOptime(const Timestamp& opTime) {
    // Make sure secs and inc wouldn't be negative if treated as signed. This ensures that they
    // don't sort differently when put in a RecordId. It also avoids issues with Null/Invalid
    // RecordIds
    if (opTime.getSecs() > uint32_t(std::numeric_limits<int32_t>::max()))
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts secs too high");

    if (opTime.getInc() > uint32_t(std::numeric_limits<int32_t>::max()))
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts inc too high");

    const RecordId out = RecordId(opTime.getSecs(), opTime.getInc());
    if (out <= RecordId::min())
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts too low");
    if (out >= RecordId::max())
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts too high");

    return StatusWith<RecordId>(out);
}

StatusWith<RecordId> keyForOptime(const Timestamp& opTime, OplogKeyVersion version) {
    switch (version) {
        case OplogKeyVersion::kV1:
            // v1 keeps the upstream packing and its INT32_MAX secs ceiling verbatim.
            return keyForOptime(opTime);
        case OplogKeyVersion::kV2:
            break;
        default:
            return StatusWith<RecordId>(
                ErrorCodes::BadValue,
                str::stream() << "Unsupported oplog key encoding version: "
                              << static_cast<int>(version));
    }

    // v2 carries inc in 31 bits; the LogicalClock rolls seconds forward before inc overflows.
    if (opTime.getInc() > uint32_t(std::numeric_limits<int32_t>::max()))
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts inc too high");

    const RecordId out = makeOplogKeyV2(opTime.getSecs(), opTime.getInc());
    if (out <= RecordId::min())
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts too low");
    // Rejects the final representable key (secs=UINT32_MAX with max inc == RecordId::max()).
    if (out >= RecordId::max())
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts too high");

    return StatusWith<RecordId>(out);
}

Timestamp oplogKeyToOptime(RecordId key, OplogKeyVersion version) {
    const uint64_t repr = static_cast<uint64_t>(key.repr());
    switch (version) {
        case OplogKeyVersion::kV1:
            return Timestamp(static_cast<uint32_t>(repr >> 32), static_cast<uint32_t>(repr));
        case OplogKeyVersion::kV2:
            return Timestamp(static_cast<uint32_t>(repr >> 31),
                             static_cast<uint32_t>(repr & 0x7FFFFFFFu));
    }

    severe() << "Unknown oplog key encoding version: " << static_cast<int>(version);
    fassertFailed(40801);
}

/**
 * data and len must be the arguments from RecordStore::insert() on an oplog collection.
 */
StatusWith<RecordId> extractKey(const char* data, int len) {
    return extractKey(data, len, OplogKeyVersion::kV1);
}

StatusWith<RecordId> extractKey(const char* data, int len, OplogKeyVersion version) {
    // Use the latest BSON validation version. Oplog entries are allowed to contain decimal data
    // even if decimal is disabled.
    DEV invariant(validateBSON(data, len, BSONVersion::kLatest).isOK());

    const BSONObj obj(data);
    const BSONElement elem = obj["ts"];
    if (elem.eoo())
        return StatusWith<RecordId>(ErrorCodes::BadValue, "no ts field");
    if (elem.type() != bsonTimestamp)
        return StatusWith<RecordId>(ErrorCodes::BadValue, "ts must be a Timestamp");

    return keyForOptime(elem.timestamp(), version);
}

}  // namespace oploghack
}  // namespace mongo
