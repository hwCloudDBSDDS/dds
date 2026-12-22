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

#include "mongo/platform/basic.h"

#include <cstdlib>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "mongo/base/string_data.h"
#include "mongo/bson/bsonobj.h"
#include "mongo/bson/bsonobjbuilder.h"
#include "mongo/bson/timestamp.h"
#include "mongo/db/record_id.h"
#include "mongo/db/storage/oplog_hack.h"
#include "mongo/db/storage/wiredtiger/wiredtiger_oplog_migration.h"
#include "mongo/db/storage/wiredtiger/wiredtiger_util.h"
#include "mongo/stdx/memory.h"
#include "mongo/unittest/temp_dir.h"
#include "mongo/unittest/unittest.h"
#include "mongo/util/assert_util.h"
#include "mongo/util/mongoutils/str.h"

namespace mongo {

using oploghack::OplogKeyVersion;

namespace {

const char kCatalogUri[] = "table:_mdb_catalog";
const char kStagingUri[] = "table:oplog_migration_v2_staging";
const char kFinalIdent[] = "collection-1--42";
const char kFinalUri[] = "table:collection-1--42";
const char kOplogNs[] = "local.oplog.rs";
const char kOtherNs[] = "local.foo";

std::string oplogTableConfig(int version) {
    return str::stream()
        << "key_format=q,value_format=u,"
        << "app_metadata=(formatVersion=1,oplogKeyExtractionVersion=" << version << "),"
        << "log=(enabled=true)";
}

BSONObj makeOplogDoc(Timestamp ts) {
    BSONObjBuilder b;
    b.appendTimestamp("ts", ts.asULL());
    b.append("op", "i");
    b.appendInt("wall", static_cast<int>(ts.getSecs()));
    return b.obj();
}

Timestamp makeOplogTs(int i) {
    return Timestamp(static_cast<unsigned>(1500000000u + i), static_cast<unsigned>(100u + i));
}

class WiredTigerMigrationTest : public unittest::Test {
public:
    virtual void setUp() {
        _dbpath.reset(new unittest::TempDir("wt_oplog_migration"));
        const std::string config = "create,";
        ASSERT_OK(wtRCToStatus(wiredtiger_open(
            _dbpath->path().string().c_str(), nullptr, config.c_str(), &_conn)));
        ASSERT(_conn);
        invariantWTOK(_conn->open_session(_conn, nullptr, nullptr, &_session));
    }

    virtual void tearDown() {
        if (_session) {
            invariantWTOK(_session->close(_session, nullptr));
            _session = nullptr;
        }
        if (_conn) {
            invariantWTOK(_conn->close(_conn, nullptr));
            _conn = nullptr;
        }
        _dbpath.reset();
    }

protected:
    void createCatalog() {
        invariantWTOK(
            _session->create(_session, kCatalogUri, "key_format=q,value_format=u,"));
    }

    // Mirrors KVCatalog's entry format: {"ns", "ident"} plus an optional top-level
    // "idxIdent" sub-object ({<indexName>: <ident>}), which putMetaData appends when the
    // collection has secondary indexes (kv_catalog.cpp:495-513). The KVCatalog never
    // writes separate catalog rows for indexes.
    void addCatalogEntry(StringData ns, StringData ident, const BSONObj& idxIdent = BSONObj()) {
        BSONObjBuilder b;
        b.append("ns", ns);
        b.append("ident", ident);
        if (!idxIdent.isEmpty()) {
            b.append("idxIdent", idxIdent);
        }
        BSONObj doc = b.obj();
        WT_CURSOR* cursor = nullptr;
        invariantWTOK(_session->open_cursor(_session, kCatalogUri, nullptr, nullptr, &cursor));
        cursor->set_key(cursor, static_cast<int64_t>(_nextCatalogRid++));
        WT_ITEM value;
        value.data = doc.rawData();
        value.size = doc.objsize();
        cursor->set_value(cursor, &value);
        invariantWTOK(cursor->insert(cursor));
        invariantWTOK(cursor->close(cursor));
    }

    void createTable(const char* uri, int version) {
        invariantWTOK(
            _session->create(_session, uri, oplogTableConfig(version).c_str()));
    }

    void insertEntry(const char* uri, OplogKeyVersion version, Timestamp ts, const BSONObj& doc) {
        auto keyStatus = oploghack::keyForOptime(ts, version);
        ASSERT_OK(keyStatus.getStatus());
        insertRawKey(uri, keyStatus.getValue().repr(), doc);
    }

    void insertRawKey(const char* uri, int64_t rawKey, const BSONObj& doc) {
        WT_CURSOR* cursor = nullptr;
        invariantWTOK(_session->open_cursor(_session, uri, nullptr, nullptr, &cursor));
        cursor->set_key(cursor, rawKey);
        WT_ITEM value;
        value.data = doc.rawData();
        value.size = doc.objsize();
        cursor->set_value(cursor, &value);
        invariantWTOK(cursor->insert(cursor));
        invariantWTOK(cursor->close(cursor));
    }

    // Returns the parsed oplogKeyExtractionVersion of the table's metadata; -1 when the
    // table does not exist, 0 when the metadata carries no marker field.
    int readVersion(const char* uri) {
        WT_CURSOR* cursor = nullptr;
        int ret = _session->open_cursor(_session, "metadata:create", nullptr, nullptr, &cursor);
        if (ret == WT_NOTFOUND || ret == ENOENT) {
            return -1;
        }
        invariantWTOK(ret);
        cursor->set_key(cursor, uri);
        ret = cursor->search(cursor);
        if (ret == WT_NOTFOUND || ret == ENOENT) {
            invariantWTOK(cursor->close(cursor));
            return -1;
        }
        invariantWTOK(ret);
        const char* config = nullptr;
        invariantWTOK(cursor->get_value(cursor, &config));
        invariantWTOK(cursor->close(cursor));
        const std::string configStr(config);
        const std::string needle = "oplogKeyExtractionVersion=";
        const size_t pos = configStr.find(needle);
        if (pos == std::string::npos) {
            return 0;
        }
        return std::atoi(configStr.c_str() + pos + needle.size());
    }

    std::string readConfig(const char* uri) {
        WT_CURSOR* cursor = nullptr;
        invariantWTOK(
            _session->open_cursor(_session, "metadata:create", nullptr, nullptr, &cursor));
        cursor->set_key(cursor, uri);
        int ret = cursor->search(cursor);
        if (ret == WT_NOTFOUND || ret == ENOENT) {
            invariantWTOK(cursor->close(cursor));
            return "<absent>";
        }
        invariantWTOK(ret);
        const char* config = nullptr;
        invariantWTOK(cursor->get_value(cursor, &config));
        invariantWTOK(cursor->close(cursor));
        return std::string(config);
    }

    long long countEntries(const char* uri) {
        WT_CURSOR* cursor = nullptr;
        invariantWTOK(_session->open_cursor(_session, uri, nullptr, nullptr, &cursor));
        long long count = 0;
        int ret = 0;
        while ((ret = cursor->next(cursor)) == 0) {
            ++count;
        }
        invariant(ret == WT_NOTFOUND);
        invariantWTOK(cursor->close(cursor));
        return count;
    }

    std::set<int64_t> collectKeys(const char* uri) {
        WT_CURSOR* cursor = nullptr;
        invariantWTOK(_session->open_cursor(_session, uri, nullptr, nullptr, &cursor));
        std::set<int64_t> keys;
        int ret = 0;
        while ((ret = cursor->next(cursor)) == 0) {
            int64_t rawKey = 0;
            invariantWTOK(cursor->get_key(cursor, &rawKey));
            keys.insert(rawKey);
        }
        invariant(ret == WT_NOTFOUND);
        invariantWTOK(cursor->close(cursor));
        return keys;
    }

    OplogKeyVersion runMigration() {
        return migrateOplogKeyVersions(_conn, _dbpath->path().string());
    }

    bool stagingExists() {
        return readVersion(kStagingUri) != -1;
    }

    unittest::TempDir* dbpath() {
        return _dbpath.get();
    }

private:
    std::unique_ptr<unittest::TempDir> _dbpath;
    WT_CONNECTION* _conn = nullptr;
    WT_SESSION* _session = nullptr;
    int64_t _nextCatalogRid = 1000;
};

// T1 / NOOP: a fresh dbpath has neither catalog nor oplog tables; migration is a no-op.
TEST(WiredTigerMigrationTest, FreshDeploymentDoesNothing) {
    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1), static_cast<int>(runMigration()));
    ASSERT_EQUALS(-1, readVersion(kFinalUri));
    ASSERT(!stagingExists());
}

// T2 / S0 happy path: v1 table with entries migrates to v2; values are copied verbatim,
// keys are re-encoded, and the config string changes only in the marker field (AC-M5).
TEST(WiredTigerMigrationTest, MigratesV1TableToV2) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 1);

    std::map<unsigned long long, BSONObj> originals;
    for (int i = 0; i < 3; ++i) {
        Timestamp ts = makeOplogTs(i);
        BSONObj doc = makeOplogDoc(ts);
        insertEntry(kFinalUri, OplogKeyVersion::kV1, ts, doc);
        originals[ts.asULL()] = doc;
    }

    const std::string configBefore = readConfig(kFinalUri);
    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2), static_cast<int>(runMigration()));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2), readVersion(kFinalUri));
    ASSERT(!stagingExists());
    ASSERT_EQUALS(3LL, countEntries(kFinalUri));

    // AC-M5: config identical except the marker version.
    const std::string oldAssignment = "oplogKeyExtractionVersion=1";
    const std::string newAssignment = "oplogKeyExtractionVersion=2";
    const size_t pos = configBefore.find(oldAssignment);
    ASSERT_NOT_EQUALS(std::string::npos, pos);
    std::string expected = configBefore;
    expected.replace(pos, oldAssignment.size(), newAssignment);
    ASSERT_EQUALS(expected, readConfig(kFinalUri));

    // Every migrated key is positive and decodes (kV2) back to its original optime; every
    // value is byte-identical to the original document.
    std::set<int64_t> keys = collectKeys(kFinalUri);
    ASSERT_EQUALS(3ULL, keys.size());
    for (int64_t key : keys) {
        ASSERT_GREATER_THAN(key, 0LL);
        Timestamp decoded = oploghack::oplogKeyToOptime(RecordId(key), OplogKeyVersion::kV2);
        auto it = originals.find(decoded.asULL());
        ASSERT_TRUE(it != originals.end());
        WT_CURSOR* cursor = nullptr;
        invariantWTOK(_session->open_cursor(_session, kFinalUri, nullptr, nullptr, &cursor));
        cursor->set_key(cursor, key);
        invariantWTOK(cursor->search(cursor));
        WT_ITEM value;
        invariantWTOK(cursor->get_value(cursor, &value));
        BSONObj migrated(reinterpret_cast<const char*>(value.data));
        invariantWTOK(cursor->close(cursor));
        ASSERT_TRUE(migrated.binaryEqual(it->second));
    }
}

// T3 / S1: a crash during the copy leaves the staging table behind; it is dropped and the
// migration restarts from scratch.
TEST(WiredTigerMigrationTest, DropsLeftoverStagingAndMigrates) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 1);
    insertEntry(kFinalUri, OplogKeyVersion::kV1, makeOplogTs(0), makeOplogDoc(makeOplogTs(0)));
    // Partial staging leftover from a crashed attempt (W1).
    createTable(kStagingUri, 2);
    insertEntry(kStagingUri,
                OplogKeyVersion::kV2,
                makeOplogTs(1),
                makeOplogDoc(makeOplogTs(1)));

    runMigration();

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2), readVersion(kFinalUri));
    ASSERT(!stagingExists());
    ASSERT_EQUALS(1LL, countEntries(kFinalUri));
}

// T4 / S2: a crash between the drop and the rename leaves the catalog oplog ident without
// a table; the fully durable staging copy is renamed in and the data is intact.
// Scope note (review m2): this exercises the rename path only -- an in-process test cannot
// kill the connection and replay WT recovery. W4 durability holds by construction after
// the checkpoint barrier (bulk pages land in the checkpoint; drop/rename are logged DDL);
// a real crash test (mongod-level kill -9 across W1-W6) is on the slice 4 list.
TEST(WiredTigerMigrationTest, CompletesInterruptedRename) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 1);

    // Simulate the completed copy: staging v2 holds every entry re-encoded...
    std::map<unsigned long long, BSONObj> originals;
    for (int i = 0; i < 3; ++i) {
        Timestamp ts = makeOplogTs(i);
        BSONObj doc = makeOplogDoc(ts);
        insertEntry(kFinalUri, OplogKeyVersion::kV1, ts, doc);
        insertEntry(kStagingUri, OplogKeyVersion::kV2, ts, doc);
        originals[ts.asULL()] = doc;
    }
    // ...and the drop already committed (W4).
    invariantWTOK(_session->drop(_session, kFinalUri, "remove_files=true"));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2), static_cast<int>(runMigration()));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2), readVersion(kFinalUri));
    ASSERT(!stagingExists());
    ASSERT_EQUALS(3LL, countEntries(kFinalUri));
    for (int64_t key : collectKeys(kFinalUri)) {
        Timestamp decoded = oploghack::oplogKeyToOptime(RecordId(key), OplogKeyVersion::kV2);
        ASSERT_TRUE(originals.count(decoded.asULL()) == 1);
    }
}

// T5 / S3: an already-migrated table is left alone; a leftover staging table is dropped.
TEST(WiredTigerMigrationTest, DropsStaleStagingOnV2Table) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 2);
    insertEntry(kFinalUri, OplogKeyVersion::kV2, makeOplogTs(0), makeOplogDoc(makeOplogTs(0)));
    createTable(kStagingUri, 2);

    runMigration();

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV2), readVersion(kFinalUri));
    ASSERT(!stagingExists());
    ASSERT_EQUALS(1LL, countEntries(kFinalUri));
}

// N2: marker tables without a catalog oplog entry are orphaned and left untouched.
TEST(WiredTigerMigrationTest, SkipsOrphanMarkerTable) {
    createCatalog();
    addCatalogEntry(kOtherNs, "collection-9--9");
    createTable(kFinalUri, 1);
    insertEntry(kFinalUri, OplogKeyVersion::kV1, makeOplogTs(0), makeOplogDoc(makeOplogTs(0)));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1), static_cast<int>(runMigration()));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1), readVersion(kFinalUri));
    ASSERT(!stagingExists());
    ASSERT_EQUALS(1LL, countEntries(kFinalUri));
}

// Guard: a user-created index on the oplog embeds v1 RecordIds, so migration soft-refuses
// and the v1 table keeps serving. Index idents live in the oplog's own catalog entry as
// the top-level idxIdent sub-object (review C1) -- there are no separate catalog rows for
// indexes.
TEST(WiredTigerMigrationTest, RefusesMigrationWithUserIndex) {
    createCatalog();
    // One user-created index on the oplog: putMetaData appends
    // {"idxIdent": {"user_idx": <ident>}} to the collection's entry (kv_catalog.cpp:495-513).
    addCatalogEntry(kOplogNs, kFinalIdent, BSON("user_idx" << "index-5--42"));
    createTable(kFinalUri, 1);
    insertEntry(kFinalUri, OplogKeyVersion::kV1, makeOplogTs(0), makeOplogDoc(makeOplogTs(0)));

    runMigration();

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1), readVersion(kFinalUri));
    ASSERT(!stagingExists());
}

// N1: a negative record key would crash inside oplogKeyToOptime(); migration refuses and
// cleans the staging table instead, leaving the v1 table serving.
TEST(WiredTigerMigrationTest, SoftRefusesNegativeKey) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 1);
    insertRawKey(kFinalUri, -1, makeOplogDoc(makeOplogTs(0)));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1), static_cast<int>(runMigration()));

    ASSERT_EQUALS(static_cast<int>(OplogKeyVersion::kV1), readVersion(kFinalUri));
    ASSERT(!stagingExists());
}

// X: the catalog references an oplog ident whose table carries no marker field. Fail
// closed rather than guessing an encoding.
TEST(WiredTigerMigrationTest, FassertsWhenCatalogOplogHasNoMarker) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    invariantWTOK(
        _session->create(_session, kFinalUri, "key_format=q,value_format=u,"));

    ASSERT_THROWS_CODE(runMigration(), DBException, 39992);
}

// 39992: an unknown marker version is refused.
TEST(WiredTigerMigrationTest, FassertsOnUnknownMarkerVersion) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 3);

    ASSERT_THROWS_CODE(runMigration(), DBException, 39992);
}

// 39993: a table under the staging URI that does not carry the current marker version is
// foreign and refused.
TEST(WiredTigerMigrationTest, FassertsOnForeignStaging) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 1);
    insertEntry(kFinalUri, OplogKeyVersion::kV1, makeOplogTs(0), makeOplogDoc(makeOplogTs(0)));
    createTable(kStagingUri, 1);

    ASSERT_THROWS_CODE(runMigration(), DBException, 39993);
}

// 39990: marker tables exist but the catalog table itself is absent -- a foreign or
// corrupted dbpath is refused rather than opened with a guessed encoding.
TEST(WiredTigerMigrationTest, FassertsWhenCatalogTableAbsent) {
    createTable(kFinalUri, 1);

    ASSERT_THROWS_CODE(runMigration(), DBException, 39990);
}

// 39991: a second marker table that is not the catalog's oplog ident (e.g. a legacy
// local.oplog.$main surviving the rename) is refused, listing the marker URIs.
TEST(WiredTigerMigrationTest, FassertsOnExtraMarkerTable) {
    createCatalog();
    addCatalogEntry(kOplogNs, kFinalIdent);
    createTable(kFinalUri, 1);
    createTable("table:collection-9--99", 1);

    ASSERT_THROWS_CODE(runMigration(), DBException, 39991);
}

}  // namespace
}  // namespace mongo
