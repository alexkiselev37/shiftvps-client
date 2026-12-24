package fr.husi.shiftvps

import kotlinx.coroutines.delay
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource

private const val FAILURE_CONFIRMATION_MS = 1_500L
private val RECOVERY_COOLDOWN = 90.seconds

/** Survives a service reload, but a new manual selection starts a new attempt. */
internal class RecoveryBudget(private val clock: TimeSource = TimeSource.Monotonic) {
    private var revision: Long? = null
    private var lastAttempt: TimeMark? = null
    private var resetUsed = false
    private var reloadUsed = false

    fun canAttempt(selection: Long): Boolean {
        if (selection != revision) return true
        val previous = lastAttempt ?: return true
        return !reloadUsed && previous.elapsedNow() >= RECOVERY_COOLDOWN
    }

    fun verified() {
        resetUsed = false
        reloadUsed = false
    }

    fun reserve(selection: Long, reload: Boolean): Boolean {
        if (!canAttempt(selection)) return false
        if (selection != revision) {
            revision = selection
            verified()
        }
        if (reloadUsed || (!reload && resetUsed)) return false
        if (reload) reloadUsed = true else resetUsed = true
        lastAttempt = clock.markNow()
        return true
    }
}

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
