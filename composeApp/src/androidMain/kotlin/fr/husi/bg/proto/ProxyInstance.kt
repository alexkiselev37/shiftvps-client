package fr.husi.bg.proto

import fr.husi.bg.BaseService
import fr.husi.bg.ServiceEventPublisher
import fr.husi.bg.VpnService
import fr.husi.core.CoreClient
import fr.husi.database.ProxyEntity
import fr.husi.shiftvps.AndroidTunnelMeter
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import org.koin.core.context.GlobalContext

class ProxyInstance(profile: ProxyEntity, var service: BaseService.Interface? = null) :
    BoxInstance(profile) {

    var displayProfileName = profile.displayNameForService()

    var trafficLooper: TrafficLooper? = null

    /** Owns the traffic looper, cancelled in [close] so nothing outlives this instance. */
    private val looperScope = CoroutineScope(Dispatchers.Default + SupervisorJob())

    override fun launch() {
        super.launch() // start box
        val data = service?.data ?: return
        // The managed FakeIP pool is emitted only for a ShiftVPS service profile.
        val meter = if (service is VpnService && metadata.managedFakeIpv4Range != null) {
            AndroidTunnelMeter(looperScope)
        } else null
        trafficLooper = TrafficLooper(
            coreClient = GlobalContext.get().get<CoreClient>(),
            metadata = metadata,
            scope = looperScope,
            onSpeedUpdate = { stats ->
                ServiceEventPublisher.publishSpeed(stats)
                data.notification.apply {
                    if (canPostSpeed()) onSpeed(stats)
                }
            },
            onProxiedTraffic = meter?.let { it::sample },
        )
        trafficLooper?.start()
    }

    override fun close() {
        super.close()
        try {
            runBlocking { trafficLooper?.stop() }
        } finally {
            trafficLooper = null
            // Notification updates can be waiting on Main. Never join them from service shutdown.
            looperScope.cancel()
        }
    }
}
