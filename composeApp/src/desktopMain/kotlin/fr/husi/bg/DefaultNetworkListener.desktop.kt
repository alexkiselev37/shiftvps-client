package fr.husi.bg

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.net.InetAddress
import java.net.NetworkInterface

actual object DefaultNetworkListener {
    private val listeners = mutableMapOf<Any, suspend () -> Unit>()
    private val access = Mutex()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private var monitorJob: Job? = null
    private var interfaceSnapshot = emptySet<String>()

    actual suspend fun start(key: Any, listener: suspend () -> Unit) {
        access.withLock {
            listeners[key] = listener
            if (monitorJob == null) {
                interfaceSnapshot = snapshotInterfaces()
                monitorJob = scope.launch {
                    monitorInterfaces()
                }
            }
        }
        listener()
    }

    // A snapshot can include virtual adapters. Use changes as a wake-up signal only.
    actual suspend fun watchConnectivity(key: Any, listener: (Boolean) -> Unit) {
        var previous: Set<String>? = null
        start(key) {
            val current = access.withLock { physicalNetworkSnapshot(interfaceSnapshot) }
            if (previous != current) {
                previous = current
                listener(true)
            }
        }
    }

    actual suspend fun stop(key: Any) {
        access.withLock {
            listeners.remove(key)
            if (listeners.isNotEmpty()) return
            monitorJob?.cancel()
            monitorJob = null
            interfaceSnapshot = emptySet()
        }
    }

    private suspend fun monitorInterfaces() {
        while (currentCoroutineContext().isActive) {
            delay(1000)
            val callbacks = access.withLock {
                val currentSnapshot = snapshotInterfaces()
                if (currentSnapshot == interfaceSnapshot) return@withLock emptyList()
                interfaceSnapshot = currentSnapshot
                listeners.values.toList()
            }
            callbacks.forEach { callback ->
                runCatching {
                    callback()
                }
            }
        }
    }

    private fun snapshotInterfaces(): Set<String> {
        val interfaces = runCatching {
            NetworkInterface.getNetworkInterfaces()
        }.getOrNull() ?: return emptySet()
        val snapshot = LinkedHashSet<String>()
        while (interfaces.hasMoreElements()) {
            val networkInterface = interfaces.nextElement()
            val name = networkInterface.name ?: continue
            val active = runCatching {
                networkInterface.isUp && !networkInterface.isLoopback
            }.getOrDefault(false)
            if (!active) continue
            val addresses = networkInterface.interfaceAddresses.mapNotNull { address ->
                val hostAddress = address.address?.hostAddress ?: return@mapNotNull null
                "$hostAddress/${address.networkPrefixLength}"
            }.sorted()
            snapshot += "$name:${addresses.joinToString(",")}"
        }
        return snapshot
    }
}

// Starting our own tunnel must not cancel the first connection check.
private val tunnelV6 = InetAddress.getByName(VpnConstants.PRIVATE_VLAN6_CLIENT).hostAddress

internal fun physicalNetworkSnapshot(interfaces: Set<String>): Set<String> = interfaces.filterTo(mutableSetOf()) { row ->
    row.substringAfter(':').split(',').none { address ->
        address == "${VpnConstants.PRIVATE_VLAN4_CLIENT}/28" ||
            (address.endsWith("/126") && address.substringBefore('/').substringBefore('%') in
                listOf(tunnelV6, VpnConstants.PRIVATE_VLAN6_CLIENT))
    }
}
