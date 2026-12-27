package fr.husi.shiftvps

import fr.husi.bg.ServiceState
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import javax.net.ssl.SSLException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class ShiftVpsConnectivityTest {
    private val ready = ShiftVpsUiState(
        signedIn = true,
        accessState = ShiftVpsAccessState.Active,
        servers = listOf(ShiftVpsServer(1, "Finland")),
    )

    @Test
    fun routeReplacementDropsAnOfflineResultAndWaitsForTheLastLink() = runTest {
        val network = MutableStateFlow(ClientNetwork(1, true))
        val checked = mutableListOf<Long>()
        val job = launch {
            reconcileOnStableLink(network) { link ->
                checked += link.revision
                if (link.revision == 1L) network.value = ClientNetwork(2, false)
                false
            }
        }
        advanceTimeBy(60_000)
        assertEquals(listOf(1L), checked)
        network.value = ClientNetwork(3, true)
        advanceTimeBy(2_000)
        network.value = ClientNetwork(4, true)
        advanceTimeBy(3_999)
        assertEquals(listOf(1L), checked)
        advanceTimeBy(2_001)
        runCurrent()
        assertTrue(job.isCompleted)
        assertEquals(listOf(1L, 4L), checked)
    }

    @Test
    fun cancelledRotationDoesNotRestartAfterManualDisconnect() = runTest {
        val network = MutableStateFlow(ClientNetwork(1, false))
        val job = launch { reconcileOnStableLink(network) { error("must not reload") } }
        runCurrent()
        job.cancel()
        network.value = ClientNetwork(2, true)
        advanceTimeBy(60_000)
        assertTrue(job.isCancelled)
    }

    @Test
    fun handoverMeasuresOnlyTheStableNetworkAndSkipsInitialLogin() = runTest {
        val link = MutableStateFlow(ClientNetwork())
        val state = MutableStateFlow(ready)
        val surveys = mutableListOf<Long>()
        backgroundScope.launch {
            watchHandoverSurveys(link, state, { true }, testScheduler.timeSource) {
                surveys += link.value.revision
            }
        }
        runCurrent()
        link.value = ClientNetwork(1, true)
        advanceTimeBy(60_000)
        assertTrue(surveys.isEmpty())
        link.value = ClientNetwork(2, false)
        advanceTimeBy(60_000)
        link.value = ClientNetwork(3, true)
        advanceTimeBy(4_000)
        link.value = ClientNetwork(4, true)
        advanceTimeBy(6_001)
        assertEquals(listOf(4L), surveys)
        link.value = ClientNetwork(5, true)
        advanceTimeBy(30_000)
        link.value = ClientNetwork(6, true)
        advanceTimeBy(29_000)
        assertEquals(listOf(4L), surveys)
        advanceTimeBy(600_000)
        assertEquals(listOf(4L, 6L), surveys)
    }

    @Test
    fun activeTunnelGetsPriorityAndAHungSurveyCannotOccupyTheNextRecoveryCycle() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, true))
        val state = MutableStateFlow(ready.copy(serviceState = ServiceState.Connected,
            connectionHealth = ShiftVpsConnectionHealth.Checking))
        var started = 0
        var stopped = 0
        backgroundScope.launch {
            watchHandoverSurveys(link, state, { true }, testScheduler.timeSource) {
                started++
                try { awaitCancellation() } finally { stopped++ }
            }
        }
        runCurrent()
        link.value = ClientNetwork(2, true)
        advanceTimeBy(12_000)
        state.value = state.value.copy(connectionHealth = ShiftVpsConnectionHealth.Unreachable)
        advanceTimeBy(300_000)
        assertEquals(0, started)
        state.value = state.value.copy(connectionHealth = ShiftVpsConnectionHealth.Verified)
        runCurrent()
        assertEquals(1, started)
        advanceTimeBy(12_001)
        assertEquals(1, stopped)
        advanceTimeBy(300_000)
        assertEquals(1, started)
    }

    @Test
    fun handoverWaitsForFeedAndSelectionAndDoesNotRepeatAnExistingSurvey() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, false))
        val state = MutableStateFlow(ready.copy(refreshing = true))
        var measured = false
        var calls = 0
        backgroundScope.launch {
            watchHandoverSurveys(link, state, { !measured }, testScheduler.timeSource) { calls++ }
        }
        runCurrent()
        link.value = ClientNetwork(2, true)
        advanceTimeBy(15_000)
        state.value = ready.copy(probing = true)
        advanceTimeBy(10_000)
        measured = true
        state.value = ready
        advanceTimeBy(120_000)
        assertEquals(0, calls)
        measured = false
        state.value = ready.copy(preparingServerId = 1)
        link.value = ClientNetwork(3, true)
        advanceTimeBy(12_000)
        assertEquals(0, calls)
        state.value = ready
        runCurrent()
        assertEquals(1, calls)
    }

    @Test
    fun handoverCancelsOldSurveyAndNeverRunsAfterSignOut() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, true))
        val state = MutableStateFlow(ready)
        var started = 0
        var stopped = 0
        backgroundScope.launch {
            watchHandoverSurveys(link, state, { true }, testScheduler.timeSource) {
                started++
                try { awaitCancellation() } finally { stopped++ }
            }
        }
        runCurrent()
        link.value = ClientNetwork(2, true)
        advanceTimeBy(6_001)
        link.value = ClientNetwork(3, false)
        runCurrent()
        assertEquals(1, stopped)
        link.value = ClientNetwork(4, true)
        advanceTimeBy(1_000)
        state.value = ShiftVpsUiState()
        advanceTimeBy(300_000)
        assertEquals(1, started)
    }

    @Test
    fun lossCancelsStaleProbesAndOnlyTheLastStableLinkResumesRecovery() = runTest {
        val connected = MutableStateFlow(true)
        val link = MutableStateFlow(ClientNetwork(1, true))
        val started = mutableListOf<Long>()
        val cancelled = mutableListOf<Long>()
        backgroundScope.launch {
            watchRecoveryNetwork(connected, link) { current ->
                started += current.revision
                try { awaitCancellation() } finally { cancelled += current.revision }
            }
        }
        advanceTimeBy(4_001)
        assertEquals(listOf(1L), started)
        link.value = ClientNetwork(2, false)
        runCurrent()
        assertEquals(listOf(1L), cancelled)
        advanceTimeBy(300_000)
        link.value = ClientNetwork(3, true)
        advanceTimeBy(2_000)
        link.value = ClientNetwork(4, true)
        advanceTimeBy(4_001)
        assertEquals(listOf(1L, 4L), started)
        connected.value = false
        runCurrent()
        assertEquals(listOf(1L, 4L), cancelled)
        link.value = ClientNetwork(5, true)
        advanceTimeBy(300_000)
        assertEquals(listOf(1L, 4L), started)
    }

    @Test
    fun disconnectWhileWaitingForTheNetworkCancelsThePendingRecovery() = runTest {
        val connected = MutableStateFlow(true)
        val link = MutableStateFlow(ClientNetwork(1, false))
        var calls = 0
        backgroundScope.launch { watchRecoveryNetwork(connected, link) { calls++ } }
        advanceTimeBy(10_000)
        link.value = ClientNetwork(2, true)
        advanceTimeBy(3_900)
        connected.value = false
        advanceTimeBy(60_000)
        assertEquals(0, calls)
    }

    @Test
    fun retriesAreBoundedAndNewNetworkWakesAStaleFeed() = runTest {
        val link = MutableStateFlow(ClientNetwork())
        val pending = MutableStateFlow(true)
        val times = mutableListOf<Long>()
        backgroundScope.launch {
            retryFeedWhenOnline(pending, link, chooseDelay = { it.last }) { times.add(testScheduler.currentTime) }
        }
        advanceTimeBy(300_000)
        assertEquals(listOf(5_000L, 30_000L, 120_000L), times)
        link.value = ClientNetwork(1, true)
        advanceTimeBy(5_001)
        pending.value = false
        advanceTimeBy(200_000)
        assertEquals(listOf(5_000L, 30_000L, 120_000L, 305_000L), times)
    }

    @Test
    fun offlineAndFlappingLinksDoNotTriggerRequests() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, true))
        val pending = MutableStateFlow(true)
        var calls = 0
        backgroundScope.launch { retryFeedWhenOnline(pending, link, chooseDelay = { it.first }) { calls++ } }
        advanceTimeBy(4_000)
        link.value = ClientNetwork(2, false)
        advanceTimeBy(600_000)
        assertEquals(0, calls)
        link.value = ClientNetwork(3, true)
        advanceTimeBy(2_000)
        link.value = ClientNetwork(4, true)
        advanceTimeBy(4_000)
        assertEquals(0, calls)
        advanceTimeBy(1_001)
        assertEquals(1, calls)
        pending.value = false
        advanceTimeBy(30_000)
        assertEquals(1, calls)
    }

    @Test
    fun clientsOnTheSameNetworkRecoverAtDifferentTimesWithinTheOriginalBudget() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, false))
        val pending = MutableStateFlow(true)
        val early = mutableListOf<Long>()
        val late = mutableListOf<Long>()
        backgroundScope.launch {
            retryFeedWhenOnline(pending, link, chooseDelay = { it.first }) { early += testScheduler.currentTime }
        }
        backgroundScope.launch {
            retryFeedWhenOnline(pending, link, chooseDelay = { it.last }) { late += testScheduler.currentTime }
        }
        runCurrent()
        link.value = ClientNetwork(2, true)
        advanceTimeBy(600_000)
        assertEquals(listOf(4_000L, 24_000L, 96_000L), early)
        assertEquals(listOf(5_000L, 30_000L, 120_000L), late)
    }

    @Test
    fun aLinkChangeOrSuccessAtTheTimerDeadlineSuppressesStaleRequests() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, true))
        val pending = MutableStateFlow(true)
        val times = mutableListOf<Long>()
        backgroundScope.launch {
            retryFeedWhenOnline(pending, link, chooseDelay = { it.first }) { times += testScheduler.currentTime }
        }
        advanceTimeBy(4_000)
        link.value = ClientNetwork(2, true)
        advanceTimeBy(4_000)
        pending.value = false
        advanceTimeBy(300_000)
        assertTrue(times.isEmpty())
    }

    @Test
    fun successfulRefreshEndsTheSeriesAndStaysQuietOnHandover() = runTest {
        val link = MutableStateFlow(ClientNetwork(1, true))
        val pending = MutableStateFlow(true)
        val times = mutableListOf<Long>()
        backgroundScope.launch {
            retryFeedWhenOnline(pending, link, chooseDelay = { it.first }) {
                times += testScheduler.currentTime
                pending.value = false
            }
        }
        advanceTimeBy(30_000)
        link.value = ClientNetwork(2, true)
        advanceTimeBy(300_000)
        assertEquals(listOf(4_000L), times)
    }

    @Test
    fun onlyTransientFailuresRetry() {
        for (status in listOf(401, 403, 404, 429)) assertFalse(transientFeedFailure(ClientApiException("test", status)))
        assertFalse(transientFeedFailure(SSLException("test")))
        assertFalse(transientFeedFailure(ClientApiException("invalid_feed")))
        assertTrue(transientFeedFailure(ClientApiException("test", 503)))
        assertTrue(transientFeedFailure(UnknownHostException()))
        assertTrue(transientFeedFailure(SocketTimeoutException()))
    }

    @Test
    fun repeatedFailuresBackOffAndResetAfterSuccess() {
        assertEquals(listOf(10L, 20L, 40L, 60L, 60L, 30L),
            listOf(1, 2, 3, 4, 5, 0).map { nextHealthCheckMillis(it) / 1000 })
    }
}
