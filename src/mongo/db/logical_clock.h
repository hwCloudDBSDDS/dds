/**
 *    Copyright (C) 2017 MongoDB, Inc.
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

#include <limits>

#include "mongo/db/logical_time.h"
#include "mongo/stdx/mutex.h"

namespace mongo {
class ServiceContext;
class OperationContext;

/**
 * LogicalClock maintain the clusterTime for a clusterNode. Every cluster node in a replica set has
 * an instance of the LogicalClock installed as a ServiceContext decoration.
 */
class LogicalClock {
public:
    // Decorate ServiceContext with LogicalClock instance.
    static LogicalClock* get(ServiceContext* service);
    static LogicalClock* get(OperationContext* ctx);
    static void set(ServiceContext* service, std::unique_ptr<LogicalClock> logicalClock);

    static const uint32_t kMaxSignedInt = ((1U << 31) - 1);

    // Seconds ceiling for the v2 oplog-key encoding (full unsigned seconds, minus the final
    // second). The -1 is load-bearing, but NOT because of RecordId::max() collision — v2 oplog
    // keys never reach LLONG_MAX. The real invariant: reserveTicks() rolls seconds forward with
    // an unsigned `getSecs() + 1`, and LogicalTime::addTicks is a plain uint64 add with no
    // overflow check. If _clusterTime could reach (0xFFFFFFFF, k), that increment would wrap to
    // Timestamp(0, 0) — a silently minted 1970 cluster time that sorts before every historical
    // oplog entry. Capping at 0xFFFFFFFE guarantees the +1 cannot wrap, so the 40482 uassert
    // sees the true overflow value and fails fast. Raised at startup once the local oplog table
    // has been confirmed or migrated to encoding v2; see setMaxSupportedSecs().
    static const uint32_t kMaxUnsignedSecs = 0xFFFFFFFEU;

    static_assert(kMaxUnsignedSecs < std::numeric_limits<unsigned>::max(),
                  "kMaxUnsignedSecs must leave headroom for the unsigned +1 in reserveTicks()");

    static constexpr Seconds kMaxAcceptableLogicalClockDriftSecs =
        Seconds(365 * 24 * 60 * 60);  // 1 year

    /**
     * Returns the current cluster time if this is a replica set node, otherwise returns a null
     * logical time.
     */
    static LogicalTime getClusterTimeForReplicaSet(OperationContext* opCtx);

    /**
     * Creates an instance of LogicalClock.
     */
    LogicalClock(ServiceContext*);

    /**
     * The method sets current time to newTime if the newTime > current time and it passes the rate
     * check.
     *
     * Returns an error if the newTime does not pass the rate check.
     */
    Status advanceClusterTime(const LogicalTime newTime);

    /**
     * Returns the current clusterTime.
     */
    LogicalTime getClusterTime();

    /**
     * Returns the next clusterTime value and provides a guarantee that any future call to
     * reserveTicks() will return a value at least 'nTicks' ticks in the future from the current
     * clusterTime.
     */
    LogicalTime reserveTicks(uint64_t nTicks);

    /**
     * Resets current time to newTime. Should only be used for initializing this clock from an
     * oplog timestamp.
     */
    void setClusterTimeFromTrustedSource(LogicalTime newTime);

    /**
     * Raises the maximum cluster time seconds value this clock will mint or accept. Defaults to
     * kMaxSignedInt (v1 oplog-key encoding semantics: 2038-01-19 ceiling). Must be raised only
     * during startup, after the local oplog table has been confirmed or migrated to encoding v2,
     * because oplog entries minted beyond the v1 range cannot be keyed by a v1-encoded oplog
     * table. It must also run before the oplog tail is replayed into the clock
     * (initTimestampFromOplog -> setClusterTimeFromTrustedSource): a node whose 2038+ tail was
     * minted under v2 would otherwise abort at startup with 40483. Lowering the ceiling is
     * rejected so that a running clock can never regress.
     */
    void setMaxSupportedSecs(uint32_t maxSecs);

    /**
     * Returns true if the clock is enabled and can be used. Defaults to true.
     */
    bool isEnabled() const;

    /**
     * Disables the logical clock. A disabled clock won't process logical times and can't be
     * re-enabled.
     */
    void disable();

private:
    /**
     * Rate limiter for advancing cluster time. Rejects newTime if its seconds value is more than
     * kMaxAcceptableLogicalClockDriftSecs seconds ahead of this node's wall clock.
     */
    Status _passesRateLimiter_inlock(LogicalTime newTime);

    ServiceContext* const _service;

    // The mutex protects _clusterTime, _isEnabled and _maxSupportedSecs.
    mutable stdx::mutex _mutex;
    LogicalTime _clusterTime;
    bool _isEnabled{true};
    uint32_t _maxSupportedSecs{kMaxSignedInt};
};

}  // namespace mongo
