package fr.husi.shiftvps

import android.net.Network
import android.net.NetworkCapabilities
import android.os.SystemClock
import androidx.datastore.core.MultiProcessDataStoreFactory
import androidx.datastore.core.handlers.ReplaceFileCorruptionHandler
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.emptyPreferences
import androidx.datastore.preferences.core.longPreferencesKey
import androidx.datastore.preferences.core.stringPreferencesKey
import fr.husi.bg.AndroidDefaultNetworkListener
import fr.husi.database.preference.MultiProcessPreferencesSerializer
import fr.husi.repository.resolveAndroidRepository
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.time.YearMonth
import java.time.ZonedDateTime

private const val PERSIST_INTERVAL_MS = 10_000L
private val monthKey = stringPreferencesKey("month")
private val bytesKey = longPreferencesKey("mobile_bytes")

// Only the VPN process writes. The account screen reads the same private file across processes.
private val usageStore by lazy {
    MultiProcessDataStoreFactory.create(
        serializer = MultiProcessPreferencesSerializer,
        corruptionHandler = ReplaceFileCorruptionHandler { emptyPreferences() },
        produceFile = { resolveAndroidRepository().noBackupFilesDir.resolve("shiftvps-mobile.preferences_pb") },
    )
}

internal actual fun mobileTunnelUsage(): Flow<Long?>? {
    val calendarMonth = flow {
        while (true) {
            emit(YearMonth.now().toString())
            delay(60_000L)
        }
    }.distinctUntilChanged()
    return usageStore.data.combine(calendarMonth) { preferences, month ->
        preferences[bytesKey]?.takeIf { it >= 0L && preferences[monthKey] == month }
    }.catch { emit(null) }
}

internal class AndroidTunnelMeter(scope: CoroutineScope) {
    private val counter = MobileUsageCounter()
    private val job = scope.launch {
        val changes = Channel<Network?>(Channel.CONFLATED)
        var currentNetwork: Network? = null
        val observer = launch {
            for (network in changes) {
                val transport = network.transport()
                synchronized(counter) {
                    if (currentNetwork == network) counter.networkChanged(transport, SystemClock.elapsedRealtime())
                }
            }
        }
        try {
            // Share the core's physical network selection. The UI's active network can be the VPN.
            AndroidDefaultNetworkListener.start(this@AndroidTunnelMeter) { network ->
                synchronized(counter) {
                    // Invalidate immediately, even when rapid handovers coalesce before lookup.
                    if (network != currentNetwork) {
                        counter.networkChanged(TunnelTransport.Unknown, SystemClock.elapsedRealtime())
                        currentNetwork = network
                    }
                    changes.trySend(network)
                }
            }
            while (isActive) {
                delay(PERSIST_INTERVAL_MS)
                persist()
            }
        } finally {
            observer.cancel()
            changes.close()
            withContext(NonCancellable) {
                try {
                    AndroidDefaultNetworkListener.stop(this@AndroidTunnelMeter)
                } finally {
                    // This coroutine stays on the background dispatcher after its scope is cancelled.
                    persist()
                }
            }
        }
    }

    fun sample(bytes: Long, intervalMs: Int) {
        synchronized(counter) {
            if (job.isActive) counter.sample(bytes, intervalMs, SystemClock.elapsedRealtime(), ZonedDateTime.now())
        }
    }

    private suspend fun persist() {
        val delta = counter.takePending() ?: return
        try {
            withContext(NonCancellable) {
                usageStore.edit { preferences ->
                    if (delta.month != YearMonth.now()) return@edit
                    preferences[bytesKey] = delta.plusStored(preferences[monthKey], preferences[bytesKey])
                    preferences[monthKey] = delta.month.toString()
                }
            }
        } catch (error: Exception) {
            if (error is CancellationException) throw error
            // A storage error must not affect the service or replay a possibly committed delta.
        }
    }
}

private fun Network?.transport(): TunnelTransport {
    if (this == null) return TunnelTransport.Unknown
    val capabilities = runCatching {
        resolveAndroidRepository().connectivity.getNetworkCapabilities(this)
    }.getOrNull() ?: return TunnelTransport.Unknown
    return tunnelTransport(
        cellular = capabilities.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR),
        wifi = capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI),
        vpn = capabilities.hasTransport(NetworkCapabilities.TRANSPORT_VPN),
    )
}
