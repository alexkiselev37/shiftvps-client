package fr.husi.shiftvps

import androidx.datastore.preferences.core.MutablePreferences
import androidx.datastore.preferences.core.longPreferencesKey
import androidx.datastore.preferences.core.stringPreferencesKey
import fr.husi.database.DataStore
import kotlinx.serialization.encodeToString
import java.time.Instant

/** Profiles stay in Room. Their metadata and the associated entitlement are one preference update. */
internal class ShiftVpsAccessCache(
    val account: ShiftVpsAccount,
    val policy: ShiftVpsPolicy,
    val groups: List<ShiftVpsServerGroup>,
    val verifiedAt: Long,
    val deviceId: Long?,
    val feedUpdatedAt: Long?,
) {
    // A routine refresh can advance both timestamps during an Android tile probe.
    // The caller must also re-read the session, entitlement and endpoint.
    fun sameRoutePolicy(other: ShiftVpsAccessCache): Boolean =
        deviceId == other.deviceId && policy == other.policy && groups == other.groups

    companion object {
        private val ownerKey = stringPreferencesKey("shiftvps.feed_owner")
        private val deviceKey = longPreferencesKey("shiftvps.feed_device")
        private val feedTimeKey = longPreferencesKey("shiftvps.feed_updated_at")
        private val accountKey = stringPreferencesKey("shiftvps.account")
        private val policyKey = stringPreferencesKey("shiftvps.policy")
        private val groupsKey = stringPreferencesKey("shiftvps.server_groups")
        private val verifiedKey = longPreferencesKey("shiftvps.account_verified_at")

        suspend fun load(token: String): ShiftVpsAccessCache? {
            if (token.isBlank()) return null
            var result: ShiftVpsAccessCache? = null
            DataStore.configurationStore.edit { result = read(it, tokenOwner(token)) }
            return result
        }

        internal fun read(
            prefs: MutablePreferences, owner: String, now: Long = System.currentTimeMillis(),
        ): ShiftVpsAccessCache? {
            val savedOwner = prefs[ownerKey]
            if (owner.isBlank() || savedOwner != null && savedOwner != owner) return null
            val verifiedAt = prefs[verifiedKey] ?: return null
            val account = runCatching { clientJson.decodeFromString<ShiftVpsAccount>(prefs[accountKey].orEmpty()) }
                .getOrNull() ?: return null
            val policy = runCatching { clientJson.decodeFromString<ShiftVpsPolicy>(prefs[policyKey].orEmpty()).validated() }
                .getOrNull() ?: return null
            val groups = runCatching {
                clientJson.decodeFromString<List<ShiftVpsServerGroup>>(prefs[groupsKey].orEmpty())
            }.getOrDefault(emptyList())
            // Before 0.1.28 there was no owner key. Only an existing, still valid session can migrate.
            // A new sign-in writes a tombstone before saving its token, even if the previous logout failed.
            if (savedOwner == null) {
                if (cachedAccessState(account, verifiedAt, now) != ShiftVpsAccessState.Active) return null
                prefs[ownerKey] = owner
            }
            return ShiftVpsAccessCache(account, policy, groups, verifiedAt, prefs[deviceKey],
                prefs[feedTimeKey]?.takeIf { it in 1..now })
        }

        fun clear(prefs: MutablePreferences) {
            prefs[ownerKey] = ""
            prefs.remove(deviceKey)
            prefs.remove(feedTimeKey)
            prefs.remove(accountKey)
            prefs.remove(policyKey)
            prefs.remove(groupsKey)
            prefs.remove(verifiedKey)
        }

        fun save(
            prefs: MutablePreferences, owner: String, manifest: ShiftVpsManifest, verifiedAt: Long,
            feedUpdated: Boolean,
        ) {
            require(owner.isNotBlank())
            requireActiveAccount(manifest.account, Instant.ofEpochMilli(verifiedAt))
            val previousDevice = prefs[deviceKey].takeIf { prefs[ownerKey] == owner }
            requireSameDevice(previousDevice, manifest.deviceId)
            // A manifest alone must never reassign another session's profiles or revive a revoked cache.
            if (!feedUpdated && (prefs[ownerKey] != owner || manifest.deviceId == null)) {
                throw ClientApiException("invalid_manifest")
            }
            if (feedUpdated) {
                prefs[ownerKey] = owner
                prefs[groupsKey] = clientJson.encodeToString(manifest.serverGroups)
                prefs[feedTimeKey] = verifiedAt
            }
            if (manifest.deviceId != null) prefs[deviceKey] = manifest.deviceId
            else if (previousDevice == null) prefs.remove(deviceKey)
            prefs[accountKey] = clientJson.encodeToString(manifest.account)
            prefs[policyKey] = clientJson.encodeToString(manifest.policy.validated())
            prefs[verifiedKey] = verifiedAt
        }
    }
}

internal fun requireSameDevice(expected: Long?, actual: Long?) {
    if (expected != null && actual != null && actual != expected) throw ClientApiException("device_deleted", 401)
}
