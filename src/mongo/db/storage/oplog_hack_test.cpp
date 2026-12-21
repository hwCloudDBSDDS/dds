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
 *    for all of the code used other than as permitted herein. If you modify
 *    file(s) with this exception, you may extend this exception to your
 *    version of the file(s), but you are not obligated to do so. If you do not
 *    wish to do so, delete this exception statement from your version. If you
 *    delete this exception statement from all source files in the program,
 *    then also delete it in the license file.
 */

#include "mongo/db/storage/oplog_hack.h"

#include <limits>
#include <vector>

#include "mongo/bson/timestamp.h"
#include "mongo/db/jsobj.h"
#include "mongo/db/record_id.h"
#include "mongo/unittest/unittest.h"

namespace mongo {
namespace oploghack {
namespace {

constexpr uint32_t kInt32Max = std::numeric_limits<int32_t>::max();
constexpr uint32_t kSecs2038 = kInt32Max + 1u;  // first second past 2038-01-19T03:14:07Z

TEST(OplogKeyVersion, V1RejectsSecsAboveSignedInt32Max) {
    const Timestamp ts(kSecs2038, 1);
    const auto key = keyForOptime(ts);
    ASSERT_FALSE(key.isOK());
    ASSERT_EQUALS(ErrorCodes::BadValue, key.getStatus().code());
}

TEST(OplogKeyVersion, V1KeepsUpstreamPacking) {
    const Timestamp ts(100, 7);
    const auto key = keyForOptime(ts);
    ASSERT_OK(key.getStatus());
    ASSERT_EQUALS((uint64_t(100) << 32) | uint64_t(7), static_cast<uint64_t>(key.getValue().repr()));
}

TEST(OplogKeyVersion, V2AcceptsSecsAcross2038Boundary) {
    const Timestamp ts(kSecs2038, 5);
    const auto key = keyForOptime(ts, OplogKeyVersion::kV2);
    ASSERT_OK(key.getStatus());
    ASSERT_EQUALS((uint64_t(kSecs2038) << 31) | uint64_t(5),
                  static_cast<uint64_t>(key.getValue().repr()));
}

TEST(OplogKeyVersion, V2OrderingIsMonotonicAcross2038Boundary) {
    // The critical ordering property: the last v2-representable tick before 2038 must sort
    // strictly before the first tick past 2038, and before every later tick.
    const auto lastBefore = keyForOptime(Timestamp(kInt32Max, kInt32Max), OplogKeyVersion::kV2);
    const auto firstAfter = keyForOptime(Timestamp(kSecs2038, 0), OplogKeyVersion::kV2);
    const auto later = keyForOptime(Timestamp(kSecs2038 + 1, 0), OplogKeyVersion::kV2);
    ASSERT_OK(lastBefore.getStatus());
    ASSERT_OK(firstAfter.getStatus());
    ASSERT_OK(later.getStatus());
    ASSERT_LESS_THAN(lastBefore.getValue().repr(), firstAfter.getValue().repr());
    ASSERT_LESS_THAN(firstAfter.getValue().repr(), later.getValue().repr());
}

TEST(OplogKeyVersion, V2RoundTripsBoundaryTimestamps) {
    const std::vector<Timestamp> cases = {
        {0, kInt32Max},
        {kInt32Max, 0},
        {kSecs2038, 0},
        {kSecs2038, 5},
        {kV2MaxSecs, kInt32Max - 1u},
        {kV2MaxSecs, kInt32Max},
    };

    for (const auto& ts : cases) {
        const auto key = keyForOptime(ts, OplogKeyVersion::kV2);
        ASSERT_OK(key.getStatus());
        const auto decoded = oplogKeyToOptime(key.getValue(), OplogKeyVersion::kV2);
        ASSERT_EQUALS(ts.getSecs(), decoded.getSecs());
        ASSERT_EQUALS(ts.getInc(), decoded.getInc());
    }
}

TEST(OplogKeyVersion, V2ZeroTimestampYieldsNullRecordId) {
    // A (0, 0) v2 key reprs to 0, which is the Null RecordId (kNullRepr), not a distinct "zero"
    // key. Pre-existing quirk inherited from the packed-int64 repr; called out explicitly so the
    // roundtrip above is not mistaken for ordinary encoding behavior.
    const auto key = keyForOptime(Timestamp(0, 0), OplogKeyVersion::kV2);
    ASSERT_OK(key.getStatus());
    ASSERT_TRUE(key.getValue().isNull());
    const auto decoded = oplogKeyToOptime(key.getValue(), OplogKeyVersion::kV2);
    ASSERT_EQUALS(0u, decoded.getSecs());
    ASSERT_EQUALS(0u, decoded.getInc());
}

TEST(OplogKeyVersion, V2RoundTripsViaExtractKey) {
    const Timestamp ts(kSecs2038, 9);
    BSONObj obj = BSON("ts" << ts);
    const auto key = extractKey(obj.objdata(), obj.objsize(), OplogKeyVersion::kV2);
    ASSERT_OK(key.getStatus());
    const auto decoded = oplogKeyToOptime(key.getValue(), OplogKeyVersion::kV2);
    ASSERT_EQUALS(ts.getSecs(), decoded.getSecs());
    ASSERT_EQUALS(ts.getInc(), decoded.getInc());
}

TEST(OplogKeyVersion, V2RejectsIncAboveSignedInt32Max) {
    const auto key = keyForOptime(Timestamp(100, kInt32Max + 1u), OplogKeyVersion::kV2);
    ASSERT_FALSE(key.isOK());
    ASSERT_EQUALS(ErrorCodes::BadValue, key.getStatus().code());
}

TEST(OplogKeyVersion, V2RejectsSecsAboveClockCap) {
    // secs beyond kV2MaxSecs (== LogicalClock::kMaxUnsignedSecs) must be refused: the encoding is
    // exactly as wide as the clock, never wider.
    const auto key = keyForOptime(Timestamp(kV2MaxSecs + 1u, kInt32Max), OplogKeyVersion::kV2);
    ASSERT_FALSE(key.isOK());
    ASSERT_EQUALS(ErrorCodes::BadValue, key.getStatus().code());
}

TEST(OplogKeyVersion, V1ExtractKeyRejectsSecsPast2038) {
    BSONObj obj = BSON("ts" << Timestamp(kSecs2038, 1));
    const auto key = extractKey(obj.objdata(), obj.objsize());
    ASSERT_FALSE(key.isOK());
    ASSERT_EQUALS(ErrorCodes::BadValue, key.getStatus().code());
}

TEST(OplogKeyVersion, V1ExtractKeyKeepsUpstreamBehaviorInside2038) {
    const Timestamp ts(100, 7);
    BSONObj obj = BSON("ts" << ts);
    const auto key = extractKey(obj.objdata(), obj.objsize());
    ASSERT_OK(key.getStatus());
    ASSERT_EQUALS((uint64_t(100) << 32) | uint64_t(7), static_cast<uint64_t>(key.getValue().repr()));
}

TEST(OplogKeyVersion, UnpackRejectsUnknownVersion) {
    const auto key = keyForOptime(Timestamp(100, 1), OplogKeyVersion::kV2);
    ASSERT_OK(key.getStatus());
    ASSERT_THROWS(oplogKeyToOptime(key.getValue(), static_cast<OplogKeyVersion>(99)),
                  DBException);
}

TEST(OplogKeyVersion, KeyForOptimeRejectsUnknownVersion) {
    const auto key = keyForOptime(Timestamp(100, 1), static_cast<OplogKeyVersion>(99));
    ASSERT_FALSE(key.isOK());
    ASSERT_EQUALS(ErrorCodes::BadValue, key.getStatus().code());
}

TEST(OplogKeyVersion, ParseMetadataMissingFieldFailsClosed) {
    // A persisted oplog table without a readable encoding version must never be opened with a
    // guessed encoding; 39998 is the fork's ops-recognized gate code.
    ASSERT_THROWS_CODE(parseOplogKeyExtractionVersion(BSONObj()), DBException, 39998);
}

TEST(OplogKeyVersion, ParseMetadataNonNumericFieldFailsClosed) {
    ASSERT_THROWS_CODE(
        parseOplogKeyExtractionVersion(BSON("oplogKeyExtractionVersion" << "bogus")),
        DBException,
        39998);
}

TEST(OplogKeyVersion, ParseMetadataOneYieldsV1) {
    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1),
                  static_cast<int>(parseOplogKeyExtractionVersion(
                      BSON("oplogKeyExtractionVersion" << 1))));
}

TEST(OplogKeyVersion, ParseMetadataTwoYieldsV2) {
    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2),
                  static_cast<int>(parseOplogKeyExtractionVersion(
                      BSON("oplogKeyExtractionVersion" << 2))));
}

TEST(OplogKeyVersion, ParseMetadataNumberLongTwoYieldsV2) {
    ASSERT_EQUALS(
        static_cast<int>(OplogKeyVersion::kV2),
        static_cast<int>(parseOplogKeyExtractionVersion(
            BSON("oplogKeyExtractionVersion" << NumberLong(2)))));
}

TEST(OplogKeyVersion, ParseMetadataZeroFailsClosed) {
    ASSERT_THROWS_CODE(
        parseOplogKeyExtractionVersion(BSON("oplogKeyExtractionVersion" << 0)),
        DBException,
        40804);
}

TEST(OplogKeyVersion, ParseMetadataThreeFailsClosed) {
    ASSERT_THROWS_CODE(
        parseOplogKeyExtractionVersion(BSON("oplogKeyExtractionVersion" << 3)),
        DBException,
        40804);
}

TEST(OplogKeyVersion, ParseMetadataNonIntegralDoubleFailsClosed) {
    // safeNumberLong() would silently truncate 1.5 into kV1; the parse must refuse it first.
    ASSERT_THROWS_CODE(
        parseOplogKeyExtractionVersion(BSON("oplogKeyExtractionVersion" << 1.5)),
        DBException,
        40804);
}

}  // namespace
}  // namespace oploghack
}  // namespace mongo
