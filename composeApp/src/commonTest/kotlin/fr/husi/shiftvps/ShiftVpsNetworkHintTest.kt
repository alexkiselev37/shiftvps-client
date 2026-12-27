package fr.husi.shiftvps

import fr.husi.bg.ServiceState
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ShiftVpsNetworkHintTest {
    private val first = ServerCandidate(1, "one", "One", checked = true, probeFailure = ServerProbeFailure.Timeout)
    private val second = ServerCandidate(2, "two", "Two", checked = true, probeFailure = ServerProbeFailure.Dns)

    @Test
    fun requireCompletedNetworkFailuresAcrossLocations() {
        assertTrue(surveySuggestsNetworkChange(listOf(first, second), 2))
        assertFalse(surveySuggestsNetworkChange(listOf(first, second), 1))
        assertFalse(surveySuggestsNetworkChange(listOf(first, first), 2))
        assertFalse(surveySuggestsNetworkChange(listOf(first, second.copy(checked = false)), 2))
        assertFalse(surveySuggestsNetworkChange(listOf(first, second.copy(checking = true)), 2))
        assertFalse(surveySuggestsNetworkChange(listOf(first, second.copy(latencyMs = 62)), 2))
        for (error in ServerProbeFailure.entries - setOf(ServerProbeFailure.Dns, ServerProbeFailure.Timeout)) {
            assertFalse(surveySuggestsNetworkChange(listOf(first, second.copy(probeFailure = error)), 2))
        }
    }

    @Test
    fun liveConnectionTakesPrecedenceOverFailedSurvey() {
        val state = ShiftVpsUiState(serviceState = ServiceState.Connected, surveyNetworkFailure = true,
            connectionHealth = ShiftVpsConnectionHealth.Unreachable)
        assertTrue(state.suggestNetworkChange)
        assertFalse(state.copy(networkUnavailable = true).suggestNetworkChange)
        assertFalse(state.copy(probing = true).suggestNetworkChange)
        assertFalse(state.copy(connectionHealth = ShiftVpsConnectionHealth.Verified).suggestNetworkChange)
        assertFalse(state.copy(connectionHealth = ShiftVpsConnectionHealth.Checking).suggestNetworkChange)
        assertTrue(state.copy(serviceState = ServiceState.Stopped).suggestNetworkChange)
    }
}
