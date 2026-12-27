package fr.husi.shiftvps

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
            retryFeedWhenOnline(pending, link) { times.add(testScheduler.currentTime) }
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
        backgroundScope.launch { retryFeedWhenOnline(pending, link) { calls++ } }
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
