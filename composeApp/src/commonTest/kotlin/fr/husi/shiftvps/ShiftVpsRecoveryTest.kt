package fr.husi.shiftvps

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class ShiftVpsRecoveryTest {
    @Test
    fun inconclusiveFirstResponseDoesNotShowAnOutageDuringRealTraffic() {
        assertEquals(unknown, firstResponseHealth(stalled, 500L, 600L))
        assertEquals(stalled, firstResponseHealth(stalled, 500L, 500L))
        assertEquals(stalled, firstResponseHealth(stalled, 500L, 0L))
        assertEquals(stalled, firstResponseHealth(stalled, null, 600L))
        assertEquals(ok, firstResponseHealth(ok, 500L, 600L))
    }

    @Test
    fun staleRouteCannotConsumeBudgetOrLeaveTheWrongSelection() = runTest {
        var selected = 1L
        var attempts = 0
        var reloads = 0
        var valid = true
        val changed = commitRouteChange(
            persist = { selected = 2L; valid = false },
            rollback = { selected = 1L },
            current = { valid },
            reserve = { attempts++; true },
        ) { reloads++ }
        assertFalse(changed)
        assertEquals(1L, selected)
        assertEquals(0, attempts)
        assertEquals(0, reloads)
    }

    @Test
    fun cancelledProfileWriteRestoresSelection() = runTest {
        var selected = 1L
        assertFailsWith<CancellationException> {
            commitRouteChange(
                persist = { selected = 2L; throw CancellationException() },
                rollback = { selected = 1L },
                current = { true },
                reserve = { true },
            ) { error("must not reload") }
        }
        assertEquals(1L, selected)
    }

    @Test
    fun addressChangesAreIndependentOfDisplayNamesAndRowReuse() {
        val old = mapOf(1L to "A")
        assertTrue(endpointChanged(1L, old, listOf(ServerCandidate(1, "B", "FI"))))
        assertTrue(endpointChanged(1L, old, emptyList()))
        assertFalse(endpointChanged(1L, old, listOf(ServerCandidate(1, "A", "Finland"))))
    }

    private val stalled = ShiftVpsConnectionHealth.Unreachable
    private val ok = ShiftVpsConnectionHealth.Verified
    private val unknown = ShiftVpsConnectionHealth.Unknown

    @Test
    fun `active row uses the working target and preserves its measured latency`() = runTest {
        val primary = ShiftVpsPolicy.ALLOWED_PROBE_URLS.first()
        val result = probeActivePath(primary) { url ->
            if (url == primary) ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
            else ServerProbeResult.Success(210)
        }
        assertEquals(ServerProbeResult.Success(210), result)
    }

    @Test
    fun `a transient outage or a core error cannot trigger a reset`() = runTest {
        var calls = 0
        assertEquals(ok, confirmActivePath({ if (++calls == 1) stalled else ok }, { 0L }))
        assertEquals(2, calls)
        calls = 0
        assertEquals(unknown, confirmActivePath({ calls++; unknown }, { null }))
        assertEquals(1, calls)
    }

    @Test
    fun `ongoing proxy traffic protects the session through both rounds`() = runTest {
        for (arrivesIn in 1..2) {
            var bytes = 100L
            var checks = 0
            assertEquals(unknown, confirmActivePath({
                if (++checks == arrivesIn) bytes += 10
                stalled
            }, { bytes }))
            assertEquals(arrivesIn, checks)
        }
    }

    @Test
    fun `two independent rounds must fail and cancellation always wins`() = runTest {
        var checks = 0
        assertEquals(stalled, confirmActivePath({ checks++; stalled }, { null }))
        assertEquals(2, checks)
        assertFailsWith<CancellationException> {
            confirmActivePath({ throw CancellationException() }, { 0L })
        }
    }

    @Test
    fun `one network reset and one verified reload at most per outage with cooldown`() {
        val clock = TestTimeSource()
        val budget = RecoveryBudget(clock)
        assertTrue(budget.reserve(1, reload = false))
        assertFalse(budget.reserve(1, reload = true))
        clock += 90.seconds
        assertFalse(budget.reserve(1, reload = false))
        assertTrue(budget.reserve(1, reload = true))
        clock += 120.seconds
        assertFalse(budget.reserve(1, reload = true))
        assertFalse(budget.reserve(1, reload = false))
        budget.renew()
        assertTrue(budget.reserve(1, reload = true))
        budget.renew()
        assertFalse(budget.reserve(1, reload = true))
        assertTrue(budget.reserve(2, reload = false))
    }

    @Test
    fun handoverRearmsAStalledRouteWithoutResettingTheCooldownOrLoopingOnReload() {
        val clock = TestTimeSource()
        val budget = RecoveryBudget(clock)
        val wifi = ClientNetwork(1, true)
        val cellular = ClientNetwork(2, true)
        budget.networkReady(wifi)
        assertTrue(budget.reserve(1, reload = true))
        clock += 45.seconds
        budget.networkReady(cellular)
        assertFalse(budget.reserve(1, reload = false))
        clock += 45.seconds
        assertTrue(budget.reserve(1, reload = true))
        clock += 120.seconds
        budget.networkReady(cellular)
        assertFalse(budget.reserve(1, reload = true))
        budget.networkReady(ClientNetwork(4, true))
        assertTrue(budget.reserve(1, reload = false))
    }

    @Test
    fun rotationNeverFollowsAReusedIdIntoANewSessionOrAnotherLocation() {
        val target = RouteRefresh(1, 23, 4, 17)
        assertTrue(target.stillSelected(1, 4, 17))
        assertFalse(target.stillSelected(1, 5, 17))
        assertFalse(target.stillSelected(1, 4, 18))
        assertFalse(target.stillSelected(2, 4, 17))
        val direct = ServerCandidate(1, "a".repeat(64), "FI")
        val backup = ServerCandidate(2, "b".repeat(64), "FI 2")
        val rows = listOf(direct, backup)
        val group = ShiftVpsServerGroup("fi", "FI", rows.map { it.endpointId })
        val cluster = serverClusters(rows, listOf(group)).single()
        assertTrue(cluster.matchesCheckedRoute(2, rows, listOf(direct, backup.copy(latencyMs = 42)), listOf(group)))
        val repointed = backup.copy(endpointId = "c".repeat(64))
        val newGroup = group.copy(endpointIds = listOf(direct.endpointId, repointed.endpointId))
        assertFalse(cluster.matchesCheckedRoute(2, rows, listOf(direct, repointed), listOf(newGroup)))
        assertFalse(cluster.matchesCheckedRoute(2, rows, rows, listOf(group.copy(id = "ee"))))
        assertFalse(cluster.matchesCheckedRoute(2, rows, listOf(direct), listOf(group)))
    }

    @Test
    fun rotationChecksTheNewDirectProfileAgainstBothSitesBeforeAnyRelay() = runTest {
        val latency = ShiftVpsLatency()
        val cluster = ServerCluster(5, "Finland", listOf(2, 3), directProfileIds = listOf(3))
        val rows = listOf(ServerCandidate(1, "old", "Archived"), ServerCandidate(2, "relay", "Relay", 1),
            ServerCandidate(3, "new", "Direct"))
        val calls = mutableListOf<Long>()
        val next = findRecoveryRoute(cluster, rows, null, latency) { row, target ->
            calls += row.profileId
            if (target.testUrl == latency.testUrl) ServerProbeResult.Inconclusive(ServerProbeFailure.Dns)
            else ServerProbeResult.Success(210)
        }
        assertEquals(3L, next)
        assertEquals(listOf(3L, 3L), calls)
        assertEquals(null, findRecoveryRoute(cluster, rows, null, latency) { _, _ ->
            ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
        })
    }

    @Test
    fun freshRouteCanReachOnlyTheSecondTestSiteInTheSelectedCountry() = runTest {
        val latency = ShiftVpsLatency()
        val cluster = ServerCluster(5, "Finland", listOf(1, 2), directProfileIds = listOf(1))
        val rows = listOf(
            ServerCandidate(1, "fi-direct", "Direct"),
            ServerCandidate(2, "fi-relay", "Relay"),
            ServerCandidate(3, "ee", "Estonia", 5),
        )
        val calls = mutableListOf<Long>()
        val route = findRecoveryRoute(cluster, rows, 1, latency) { row, target ->
            calls += row.profileId
            if (row.profileId == 2L && target.testUrl != latency.testUrl) ServerProbeResult.Success(130)
            else ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
        }
        assertEquals(2L, route)
        assertEquals(listOf(1L, 1L, 2L, 2L), calls)
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun slowPrimaryLeavesTimeForTheLastAlternative() = runTest {
        for (size in listOf(2, 4)) {
            val ids = (1L..size.toLong()).toList()
            val cluster = ServerCluster(7, "Finland", ids, directProfileIds = ids.dropLast(1))
            val rows = ids.map { ServerCandidate(it, "endpoint-$it", "FI") }
            val start = testScheduler.currentTime
            val route = findRecoveryRoute(cluster, rows, 1, ShiftVpsLatency(timeoutMs = 15_000)) { candidate, _ ->
                if (candidate.profileId == ids.last()) {
                    delay(200)
                    ServerProbeResult.Success(200)
                } else {
                    delay(15_000)
                    ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
                }
            }
            assertEquals(ids.last(), route)
            assertTrue(testScheduler.currentTime - start < 30_000)
        }
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun freshRouteSearchIsBoundedAsAWholeAndRespectsCancellation() = runTest {
        val latency = ShiftVpsLatency()
        val cluster = ServerCluster(5, "Finland", listOf(1, 2))
        val rows = listOf(ServerCandidate(1, "a", "One"), ServerCandidate(2, "b", "Two"))
        var probes = 0
        val route = findRecoveryRoute(cluster, rows, 1, latency) { _, _ ->
            probes++
            delay(11_000)
            ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
        }
        assertEquals(null, route)
        assertEquals(4, probes)
        assertEquals(30_000L, testScheduler.currentTime)
        assertFailsWith<CancellationException> {
            findRecoveryRoute(cluster, rows, 1, latency) { _, _ -> throw CancellationException() }
        }
    }

    @Test
    fun `a confirmed direct session wins and a failed fresh path cannot authorize a reload`() = runTest {
        val cluster = ServerCluster(5, "Finland", listOf(1, 2), directProfileIds = listOf(1))
        val failed = ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
        val candidates = listOf(
            ServerCandidate(1, "fi-direct", "Direct", checked = true),
            ServerCandidate(2, "fi-relay", "Relay", 30, checked = true),
            ServerCandidate(3, "ee", "Estonia", 5, checked = true),
        )
        val calls = mutableListOf<Long>()
        assertEquals(1L, chooseRecoveryProfile(cluster, candidates, 2) {
            calls.add(it.profileId)
            ServerProbeResult.Success(130)
        })
        assertEquals(listOf(1L), calls)
        calls.clear()
        assertEquals(null, chooseRecoveryProfile(cluster, candidates, 1) {
            calls.add(it.profileId)
            failed
        })
        assertEquals(listOf(1L, 2L), calls)
        assertEquals(null, chooseRecoveryProfile(cluster, candidates, 3) { error("foreign profile") })
        assertFailsWith<CancellationException> {
            chooseRecoveryProfile(cluster, candidates, 1) { throw CancellationException() }
        }
    }
}
