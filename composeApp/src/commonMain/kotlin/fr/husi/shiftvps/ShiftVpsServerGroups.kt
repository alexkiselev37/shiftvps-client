package fr.husi.shiftvps

import fr.husi.bg.ServiceState
import java.security.MessageDigest

internal data class ServerCandidate(
    val profileId: Long,
    val endpointId: String,
    val name: String,
    val latencyMs: Int? = null,
    val checked: Boolean = false,
    val checking: Boolean = false,
    val probeFailure: ServerProbeFailure? = null,
    val gaming: Boolean = false,
)

internal data class ServerCluster(
    val id: Long, val name: String, val profileIds: List<Long>, val countryCode: String = "",
    val directProfileIds: List<Long> = emptyList(),
    val gaming: Boolean = false,
)

// Several profiles may all lead to one location. A partial survey or a local
// configuration error is not evidence that switching networks would help.
internal fun surveySuggestsNetworkChange(candidates: List<ServerCandidate>, locations: Int): Boolean =
    locations >= 2 && candidates.map { it.endpointId }.distinct().size >= 2 &&
        candidates.all { it.checked && !it.checking && it.latencyMs == null &&
            (it.probeFailure == ServerProbeFailure.Timeout || it.probeFailure == ServerProbeFailure.Dns) }

internal val ShiftVpsUiState.suggestNetworkChange: Boolean
    get() = surveyNetworkFailure && !networkUnavailable && !refreshing && !probing &&
        preparingServerId == null && when (serviceState) {
            ServiceState.Connected -> connectionHealth == ShiftVpsConnectionHealth.Unreachable
            ServiceState.Stopped, ServiceState.Idle -> true
            else -> false
        }

internal fun managedServiceProfileId(
    state: ServiceState, requested: Long, current: Long, managedIds: Set<Long>,
): Long? = when (state) {
    ServiceState.Connecting -> requested
    ServiceState.Connected -> current
    else -> null
}?.takeIf { it > 0 && it in managedIds }

internal fun serverClusters(candidates: List<ServerCandidate>, groups: List<ShiftVpsServerGroup>): List<ServerCluster> {
    val validGroups = groups.take(256).filter { group ->
        group.id.length in 1..128 && group.id.none(Char::isISOControl) &&
            group.name.length in 1..80 && group.name.none(Char::isISOControl) &&
            group.endpointIds.size in 1..512 && group.endpointIds.all { it.matches(Regex("[0-9a-f]{64}")) } &&
            group.directEndpointIds.size <= group.endpointIds.size &&
            group.directEndpointIds.distinct().size == group.directEndpointIds.size &&
            group.endpointIds.containsAll(group.directEndpointIds)
    }.groupBy { it.id }.values.filter { it.size == 1 }.map { it.single() }
    val claims = mutableMapOf<String, MutableList<ShiftVpsServerGroup>>()
    for (group in validGroups) {
        for (endpoint in group.endpointIds.distinct()) claims.getOrPut(endpoint) { mutableListOf() }.add(group)
    }
    val clusters = linkedMapOf<Long, ServerCluster>()
    for (candidate in candidates) {
        val authoritative = claims[candidate.endpointId]?.singleOrNull()
        if (candidate.gaming && (authoritative == null || candidate.endpointId !in authoritative.directEndpointIds)) continue
        val rowId = authoritative?.let { logicalRowId(if (candidate.gaming) "game\u0000${it.id}" else it.id) } ?: candidate.profileId
        val name = authoritative?.let { if (candidate.gaming) "Игровой · ${it.name}" else it.name } ?: candidate.name
        val old = clusters[rowId]
        val country = authoritative?.countryCode?.takeIf { it.matches(Regex("[A-Za-z]{2}")) }?.uppercase().orEmpty()
        val direct = old?.directProfileIds.orEmpty() +
            listOfNotNull(candidate.profileId.takeIf { authoritative?.directEndpointIds?.contains(candidate.endpointId) == true })
        clusters[rowId] = ServerCluster(rowId, name, old?.profileIds.orEmpty() + candidate.profileId,
            country, direct, candidate.gaming)
    }
    return clusters.values.toList()
}

/** Retest direct routes before relays. Within a tier, try new entries before old failures. */
private fun orderedMembers(cluster: ServerCluster, candidates: List<ServerCandidate>): List<ServerCandidate> =
    candidates.filter { it.profileId in cluster.profileIds && it.gaming == cluster.gaming &&
        (!cluster.gaming || it.profileId in cluster.directProfileIds) }.sortedWith(
        compareBy<ServerCandidate> { if (it.profileId in cluster.directProfileIds) 0 else 1 }
            .thenBy { it.latencyMs?.takeIf { latency -> latency > 0 } ?: Int.MAX_VALUE }
            .thenBy { it.checked },
    )

internal fun chooseProfile(
    cluster: ServerCluster,
    candidates: List<ServerCandidate>,
    pinnedProfileId: Long? = null,
): Long? {
    if (pinnedProfileId != null && pinnedProfileId in cluster.profileIds) return pinnedProfileId
    val ordered = orderedMembers(cluster, candidates)
    return (ordered.firstOrNull { (it.latencyMs ?: 0) > 0 || !it.checked } ?: ordered.firstOrNull())?.profileId
}

/** A fresh successful HTTP request on a direct route prevents any relay attempt. */
internal suspend fun chooseConnectionProfile(
    cluster: ServerCluster,
    candidates: List<ServerCandidate>,
    allowUnverified: Boolean = true,
    probe: suspend (ServerCandidate) -> ServerProbeResult,
): Long? {
    val ordered = orderedMembers(cluster, candidates)
    if (!cluster.gaming && allowUnverified && ordered.size == 1) return ordered.single().profileId
    for (candidate in ordered) {
        if (probe(candidate) is ServerProbeResult.Success) return candidate.profileId
    }
    // A test-site or core failure is inconclusive; retain the ability to try the preferred VPN route.
    return if (allowUnverified && !cluster.gaming) ordered.firstOrNull()?.profileId else null
}

internal suspend fun chooseRecoveryProfile(
    cluster: ServerCluster,
    candidates: List<ServerCandidate>,
    activeProfileId: Long,
    probe: suspend (ServerCandidate) -> ServerProbeResult,
): Long? {
    if (activeProfileId !in cluster.profileIds) return null
    // A standalone probe opens a fresh session, even for the currently selected endpoint.
    val active = candidates.firstOrNull { it.profileId == activeProfileId } ?: return null
    if (activeProfileId in cluster.directProfileIds && probe(active) is ServerProbeResult.Success) {
        return activeProfileId
    }
    val remaining = if (activeProfileId in cluster.directProfileIds) {
        candidates.filter { it.profileId != activeProfileId }
    } else candidates
    return chooseConnectionProfile(cluster, remaining, allowUnverified = false, probe = probe)
}

internal suspend fun assessActivePath(
    primaryTestUrl: String,
    checkActive: suspend (String) -> ServerProbeResult,
): ShiftVpsConnectionHealth = when (val result = probeActivePath(primaryTestUrl, checkActive)) {
    is ServerProbeResult.Success -> ShiftVpsConnectionHealth.Verified
    is ServerProbeResult.Inconclusive -> if (result.reason in pathFailures) {
        ShiftVpsConnectionHealth.Unreachable
    } else ShiftVpsConnectionHealth.Unknown
}

private val pathFailures = setOf(
    ServerProbeFailure.Timeout, ServerProbeFailure.Dns, ServerProbeFailure.Tls, ServerProbeFailure.Unknown,
)

internal suspend fun probeActivePath(
    primaryTestUrl: String,
    checkActive: suspend (String) -> ServerProbeResult,
): ServerProbeResult {
    val urls = listOf(primaryTestUrl) + ShiftVpsPolicy.ALLOWED_PROBE_URLS.filter { it != primaryTestUrl }
    var result = checkActive(urls.first())
    for (url in urls.drop(1)) {
        if (result !is ServerProbeResult.Inconclusive || result.reason !in pathFailures) return result
        result = checkActive(url)
    }
    return result
}

internal fun orderServerRows(
    servers: List<ShiftVpsServer>,
    previous: List<ShiftVpsServer>,
    probing: Boolean,
): List<ShiftVpsServer> {
    if (!probing) return rankServers(servers)
    val positions = previous.mapIndexed { index, server -> server.id to index }.toMap()
    return servers.sortedBy { positions[it.id] ?: Int.MAX_VALUE }
}

internal fun clusterRow(
    cluster: ServerCluster,
    candidates: List<ServerCandidate>,
    pinnedProfileId: Long? = null,
): ShiftVpsServer {
    val members = candidates.filter { it.profileId in cluster.profileIds }
    val measured = chooseProfile(cluster, candidates, pinnedProfileId)?.let { id -> members.firstOrNull { it.profileId == id } }
    val latency = measured?.latencyMs?.takeIf { it > 0 }
    // A failed request can also mean a bad test setup, a core error, or a test-site failure.
    val reachable = if (latency != null) true else null
    return ShiftVpsServer(cluster.id, cluster.name, latency, members.any { it.checking }, reachable,
        cluster.countryCode, cluster.gaming)
}

private fun logicalRowId(id: String): Long {
    val digest = MessageDigest.getInstance("SHA-256").digest(id.toByteArray(Charsets.UTF_8))
    return digest.take(8).fold(0L) { value, byte -> (value shl 8) or (byte.toLong() and 255L) } or Long.MIN_VALUE
}
