package fr.husi.shiftvps

import kotlinx.coroutines.flow.Flow
import java.time.YearMonth
import java.time.ZonedDateTime

/** A missing flow means the platform has no meter. Null samples mean no local observations. */
internal expect fun mobileTunnelUsage(): Flow<Long?>?

internal enum class TunnelTransport { Mobile, Wifi, Unknown }

internal fun tunnelTransport(cellular: Boolean, wifi: Boolean, vpn: Boolean): TunnelTransport = when {
    vpn || cellular == wifi -> TunnelTransport.Unknown
    cellular -> TunnelTransport.Mobile
    else -> TunnelTransport.Wifi
}

internal data class MobileUsage(val month: YearMonth, val bytes: Long) {
    fun plusStored(storedMonth: String?, storedBytes: Long?): Long {
        val sameMonth = storedMonth == month.toString()
        val previous = if (sameMonth) storedBytes?.coerceAtLeast(0L) ?: 0L else 0L
        return previous + bytes.coerceIn(0L, Long.MAX_VALUE - previous)
    }
}

/** Network callbacks, service samples and the periodic writer can run on different threads. */
internal class MobileUsageCounter {
    private var transport = TunnelTransport.Unknown
    private var changedAtMs = 0L
    private var pending: MobileUsage? = null

    @Synchronized
    fun networkChanged(value: TunnelTransport, elapsedMs: Long) {
        if (transport == value) return
        transport = value
        changedAtMs = elapsedMs
    }

    @Synchronized
    fun sample(bytes: Long, intervalMs: Int, elapsedMs: Long, now: ZonedDateTime) {
        if (bytes <= 0L || transport != TunnelTransport.Mobile) return
        // A sample covering a handover or midnight on the first cannot be split reliably.
        if (elapsedMs - changedAtMs < intervalMs) return
        val month = YearMonth.from(now)
        if (now.dayOfMonth == 1 && YearMonth.from(now.minusNanos(intervalMs * 1_000_000L)) != month) return
        val previous = pending?.takeIf { it.month == month }?.bytes ?: 0L
        pending = MobileUsage(month, previous + bytes.coerceAtMost(Long.MAX_VALUE - previous))
    }

    @Synchronized
    fun takePending(): MobileUsage? = pending.also { pending = null }
}
