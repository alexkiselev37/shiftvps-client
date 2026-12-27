package fr.husi.shiftvps

import kotlinx.coroutines.CancellationException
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
        budget.verified()
        assertTrue(budget.reserve(1, reload = true))
        budget.verified()
        assertFalse(budget.reserve(1, reload = true))
        assertTrue(budget.reserve(2, reload = false))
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
