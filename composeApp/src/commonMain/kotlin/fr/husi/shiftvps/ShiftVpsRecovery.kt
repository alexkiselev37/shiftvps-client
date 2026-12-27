package fr.husi.shiftvps

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource

private const val FAILURE_CONFIRMATION_MS = 1_500L
private val RECOVERY_COOLDOWN = 90.seconds
private val ROUTE_CHECK_LIMIT = 30.seconds

/** Survives a service reload, but a new manual selection starts a new attempt. */
internal class RecoveryBudget(private val clock: TimeSource = TimeSource.Monotonic) {
    private var revision: Long? = null
    private var network: ClientNetwork? = null
    private var lastAttempt: TimeMark? = null
    private var resetUsed = false
    private var reloadUsed = false

    fun canAttempt(selection: Long): Boolean {
        if (selection != revision) return true
        val previous = lastAttempt ?: return true
        return !reloadUsed && previous.elapsedNow() >= RECOVERY_COOLDOWN
    }

    fun renew() {
        resetUsed = false
        reloadUsed = false
    }

    /** A service reload on the same link must not rearm recovery. Keep the cooldown across handovers. */
    fun networkReady(link: ClientNetwork) {
        if (network != null && network != link && link.available == true) renew()
        network = link
    }

    fun reserve(selection: Long, reload: Boolean): Boolean {
        if (!canAttempt(selection)) return false
        if (selection != revision) {
            revision = selection
            renew()
        }
        if (reloadUsed || (!reload && resetUsed)) return false
        if (reload) reloadUsed = true else resetUsed = true
        lastAttempt = clock.markNow()
        return true
    }
}

/** Use the same independent targets as the active check and bound the whole search, not each profile. */
internal suspend fun findRecoveryRoute(
    cluster: ServerCluster,
    candidates: List<ServerCandidate>,
    activeId: Long,
    latency: ShiftVpsLatency,
    probe: suspend (ServerCandidate, ShiftVpsLatency) -> ServerProbeResult,
): Long? = withTimeoutOrNull(ROUTE_CHECK_LIMIT) {
    // Two slow targets on the first direct profile must leave time for a backup.
    // For oversized groups keep a useful minimum and enforce the outer deadline.
    val targets = ShiftVpsPolicy.ALLOWED_PROBE_URLS.size
    val perTarget = (ROUTE_CHECK_LIMIT.inWholeMilliseconds /
        cluster.profileIds.size.coerceAtLeast(1) / targets).coerceAtLeast(1_500L)
    val timeout = minOf(latency.timeoutMs, perTarget.toInt())
    chooseRecoveryProfile(cluster, candidates, activeId) { candidate ->
        probeActivePath(latency.testUrl) { url ->
            withTimeoutOrNull(perTarget) {
                probe(candidate, latency.copy(testUrl = url, timeoutMs = timeout))
            } ?: ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
        }
    }
}

/** An HTTP check can fail while users are already receiving data through the tunnel. */
internal fun firstResponseHealth(
    result: ShiftVpsConnectionHealth, before: Long?, after: Long?,
): ShiftVpsConnectionHealth = if (result == ShiftVpsConnectionHealth.Unreachable &&
    before != null && after != null && after > before) ShiftVpsConnectionHealth.Unknown else result

/** Do not interrupt a download just because the two independent test sites timed out. */
internal suspend fun confirmActivePath(
    check: suspend () -> ShiftVpsConnectionHealth,
    received: () -> Long?,
): ShiftVpsConnectionHealth {
    val before = received()
    val first = check()
    if (first != ShiftVpsConnectionHealth.Unreachable) return first
    delay(FAILURE_CONFIRMATION_MS)
    fun progressed() = before != null && received()?.let { it > before } == true
    if (progressed()) return ShiftVpsConnectionHealth.Unknown
    val second = check()
    return if (second == ShiftVpsConnectionHealth.Unreachable && progressed()) {
        ShiftVpsConnectionHealth.Unknown
    } else second
}

/** Database IDs may be retained when a feed replaces the endpoint under a familiar name. */
internal fun endpointChanged(id: Long, previous: Map<Long, String>, next: List<ServerCandidate>): Boolean =
    next.none { it.profileId == id && it.endpointId == previous[id] }

/** Called under the session write lock. Do not spend a recovery attempt on stale measurements. */
internal suspend fun commitRouteChange(
    persist: suspend () -> Unit,
    rollback: suspend () -> Unit,
    current: () -> Boolean,
    reserve: () -> Boolean,
    reload: () -> Unit,
): Boolean {
    var committed = false
    try {
        persist()
        currentCoroutineContext().ensureActive()
        if (!current() || !reserve()) return false
        reload()
        committed = true
        return true
    } finally {
        if (!committed) withContext(NonCancellable) { rollback() }
    }
}
