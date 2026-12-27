package fr.husi.shiftvps

import fr.husi.database.ProxyEntity
import fr.husi.fmt.AbstractBean
import fr.husi.fmt.naive.NaiveBean

internal fun supportsManagedTransport(bean: AbstractBean): Boolean =
    bean is NaiveBean && !bean.noPostQuantum && bean.tunnelTimeout <= 0 && bean.idleTimeout <= 0

/** Managed accounts expose built-in Naive only; external plugin apps are not bundled. */
internal suspend fun isManagedProfileCompatible(profile: ProxyEntity): Boolean {
    val bean = profile.requireBean()
    return supportsManagedTransport(bean) && bean.customOutboundJson.isEmpty() &&
        bean.customConfigJson.isEmpty() && !profile.needExternal()
}

/** Reject an unusable refresh before it can replace the last valid managed profile cache. */
internal suspend fun prepareManagedFeed(
    parsed: List<AbstractBean>,
    groups: List<ShiftVpsServerGroup> = emptyList(),
): List<AbstractBean> {
    require(parsed.size <= 256)
    val naive = parsed.filterIsInstance<NaiveBean>()
    naive.forEach { bean ->
        bean.customOutboundJson = ""
        bean.customConfigJson = ""
    }
    val compatible = naive.filter { isManagedProfileCompatible(ProxyEntity().putBean(it)) }
    if (compatible.isEmpty()) throw ClientApiException("unsupported_transport")
    compatible.forEach { bean ->
        require(bean.serverAddress != "46.182.25.146")
    }
    return withGamingProfiles(compatible, groups)
}

private const val GAME_PREFIX = "Игровой · "

/** Separate database identities keep the selected mode across reloads, Android tiles and restarts. */
internal fun AbstractBean.isGamingProfile(): Boolean =
    this is NaiveBean && udpOverTcp && name.startsWith(GAME_PREFIX)

internal fun withGamingProfiles(
    profiles: List<NaiveBean>, groups: List<ShiftVpsServerGroup>,
): List<NaiveBean> {
    // Reserve the local label. A supplied display name alone cannot opt a regular profile into gaming.
    for (profile in profiles) if (profile.name.startsWith(GAME_PREFIX)) profile.name = "ShiftVPS · " + profile.name
    if (groups.isEmpty() || profiles.none { it.udpOverTcp }) return profiles
    val candidates = profiles.mapIndexed { index, bean ->
        ServerCandidate(index + 1L, diagnosticServerId(ProxyEntity().putBean(bean)), bean.displayName())
    }
    val direct = serverClusters(candidates, groups).flatMap { it.directProfileIds }.toSet()
    val games = candidates.filter { it.profileId in direct && profiles[it.profileId.toInt() - 1].udpOverTcp }
        .distinctBy { it.endpointId }.map { candidate ->
            profiles[candidate.profileId.toInt() - 1].clone().apply { name = GAME_PREFIX + candidate.name }
        }
    return profiles + games
}
