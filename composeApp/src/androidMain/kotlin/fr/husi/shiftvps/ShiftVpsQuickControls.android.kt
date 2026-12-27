package fr.husi.shiftvps

import fr.husi.bg.withBackgroundProcess
import fr.husi.core.CoreClient
import fr.husi.database.DataStore
import fr.husi.database.ProxyEntity
import fr.husi.database.SagerDatabase
import fr.husi.database.preference.int
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import org.koin.core.context.GlobalContext

internal data class QuickServerChoice(val name: String, val profileId: Long, val selected: Boolean)

private suspend fun quickControlAccess(token: String): ShiftVpsAccessCache? =
    ShiftVpsAccessCache.load(token)?.takeIf {
        cachedAccessState(it.account, it.verifiedAt) == ShiftVpsAccessState.Active
    }

private suspend fun quickProfiles(): List<ProxyEntity> {
    val group = SagerDatabase.groupDao.allGroups().first()
        .firstOrNull { it.name == "ShiftVPS managed" } ?: return emptyList()
    return SagerDatabase.proxyDao.getByGroup(group.id).first().filter {
        isManagedProfileCompatible(it) && it.requireBean().serverAddress != "46.182.25.146"
    }
}

/** The tile and switcher preserve the cached entitlement and managed routing checks. */
internal suspend fun prepareManagedQuickConnection(profileId: Long): Boolean = withContext(Dispatchers.IO) {
    try {
        val token = platformShiftVpsTokenStore().load() ?: return@withContext false
        val saved = quickControlAccess(token) ?: return@withContext false
        val previous = DataStore.selectedProxy.get()
        val profiles = quickProfiles()
        val candidates = profiles.map { it.quickCandidate() }
        val cluster = serverClusters(candidates, saved.groups).firstOrNull { profileId in it.profileIds } ?: return@withContext false
        val policy = saved.policy
        applyManagedPolicy(policy)
        val resolved = withBackgroundProcess {
            val core = GlobalContext.get().get<CoreClient>()
            chooseConnectionProfile(cluster, candidates) { candidate ->
                val profile = profiles.first { it.id == candidate.profileId }
                probeSelectableProfile(core, profile, policy.latency)
            }
        } ?: return@withContext false
        val endpoint = candidates.first { it.profileId == resolved }.endpointId
        val profile = quickProfiles().firstOrNull {
            it.id == resolved && diagnosticServerId(it) == endpoint && it.requireBean().isGamingProfile() == cluster.gaming
        } ?: return@withContext false
        val latest = quickControlAccess(token) ?: return@withContext false
        if (!saved.sameRoutePolicy(latest) || platformShiftVpsTokenStore().load() != token ||
            DataStore.selectedProxy.get() != previous) return@withContext false
        storeManagedAndroidRouting(profile, policy)
        DataStore.selectedProxy.set(resolved)
        DataStore.configurationStore.int("shiftvps.active_policy_version").set(policy.version)
        true
    } catch (error: CancellationException) {
        throw error
    } catch (_: Exception) {
        false
    }
}

private fun ProxyEntity.quickCandidate() = ServerCandidate(
    id, diagnosticServerId(this), displayName(), ping.takeIf { it > 0 }, gaming = requireBean().isGamingProfile(),
)

internal suspend fun managedQuickServerChoices(): List<QuickServerChoice> = withContext(Dispatchers.IO) {
    val token = platformShiftVpsTokenStore().load() ?: return@withContext emptyList()
    val saved = quickControlAccess(token) ?: return@withContext emptyList()
    val profiles = quickProfiles()
    val candidates = profiles.map { it.quickCandidate() }
    val selected = DataStore.selectedProxy.get()
    serverClusters(candidates, saved.groups).mapNotNull { cluster ->
        chooseProfile(cluster, candidates, selected)?.let { profile ->
            val flag = cluster.countryCode.takeIf { it.matches(Regex("[A-Z]{2}")) }
                ?.map { Character.toChars(127397 + it.code).concatToString() }?.joinToString("")
            QuickServerChoice(listOfNotNull(flag, cluster.name).joinToString(" "), profile, selected in cluster.profileIds)
        }
    }
}
