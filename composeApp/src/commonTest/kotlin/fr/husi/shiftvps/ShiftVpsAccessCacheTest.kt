package fr.husi.shiftvps

import androidx.datastore.preferences.core.longPreferencesKey
import androidx.datastore.preferences.core.mutablePreferencesOf
import androidx.datastore.preferences.core.stringPreferencesKey
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.encodeToString
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ShiftVpsAccessCacheTest {
    private val now = 1_800_000_000_000L
    private val owner = tokenOwner("session-a")
    private val other = tokenOwner("session-b")
    private val manifest = ShiftVpsManifest(
        ShiftVpsAccount("Test", accessActive = true),
        ShiftVpsPolicy(),
        listOf(ShiftVpsServerGroup("a", "Test", listOf("endpoint"))),
        deviceId = 7L,
    )

    @Test
    fun `a valid old session migrates once without renewing its verification`() {
        val prefs = mutablePreferencesOf(
            stringPreferencesKey("shiftvps.account") to clientJson.encodeToString(manifest.account),
            stringPreferencesKey("shiftvps.policy") to clientJson.encodeToString(manifest.policy),
            longPreferencesKey("shiftvps.account_verified_at") to now - 60_000L,
        )
        val saved = assertNotNull(ShiftVpsAccessCache.read(prefs, owner, now))
        assertEquals(now - 60_000L, saved.verifiedAt)
        assertNull(saved.feedUpdatedAt)
        assertNull(ShiftVpsAccessCache.read(prefs, other, now))
        assertFalse(prefs.asMap().values.any { "session-a" in it.toString() })
    }

    @Test
    fun `legacy cache cannot migrate after expiry or clock rollback`() {
        val prefs = mutablePreferencesOf(
            stringPreferencesKey("shiftvps.account") to clientJson.encodeToString(manifest.account),
            stringPreferencesKey("shiftvps.policy") to clientJson.encodeToString(manifest.policy),
            longPreferencesKey("shiftvps.account_verified_at") to now,
        )
        assertNull(ShiftVpsAccessCache.read(prefs, owner, now + 86_400_001))
        assertNull(ShiftVpsAccessCache.read(prefs, owner, now - 1))
    }

    @Test
    fun `manifest check restores access without pretending that stale groups were refreshed`() {
        val prefs = mutablePreferencesOf()
        val yesterday = now - 86_400_001
        ShiftVpsAccessCache.save(prefs, owner, manifest, yesterday, feedUpdated = true)
        val stale = assertNotNull(ShiftVpsAccessCache.read(prefs, owner, now))
        assertEquals(ShiftVpsAccessState.Unknown, cachedAccessState(stale.account, stale.verifiedAt, now))
        ShiftVpsAccessCache.save(prefs, owner, manifest.copy(serverGroups = emptyList()), now, feedUpdated = false)
        val saved = assertNotNull(ShiftVpsAccessCache.read(prefs, owner, now))
        assertEquals(yesterday, saved.feedUpdatedAt)
        assertEquals(manifest.serverGroups, saved.groups)
        assertEquals(ShiftVpsAccessState.Active, cachedAccessState(saved.account, saved.verifiedAt, now))
        assertEquals(7L, saved.deviceId)
    }

    @Test
    fun quickControlAcceptsRenewalOnlyWhenRoutePolicyIsUnchanged() {
        val prefs = mutablePreferencesOf()
        fun snapshot(value: ShiftVpsManifest, at: Long): ShiftVpsAccessCache {
            ShiftVpsAccessCache.save(prefs, owner, value, at, feedUpdated = true)
            return assertNotNull(ShiftVpsAccessCache.read(prefs, owner, at))
        }
        val original = snapshot(manifest, now)
        assertTrue(original.sameRoutePolicy(snapshot(manifest, now + 1000)))
        assertFalse(original.sameRoutePolicy(snapshot(manifest.copy(serverGroups = emptyList()), now + 2000)))
        val updated = manifest.copy(policy = manifest.policy.copy(version = manifest.policy.version + 1))
        assertFalse(original.sameRoutePolicy(snapshot(updated, now + 3000)))
        ShiftVpsAccessCache.clear(prefs)
        assertFalse(original.sameRoutePolicy(snapshot(manifest.copy(deviceId = 8), now + 4000)))
    }

    @Test
    fun `wrong session device or entitlement cannot renew profiles`() {
        val prefs = mutablePreferencesOf()
        ShiftVpsAccessCache.save(prefs, owner, manifest, now - 1, feedUpdated = true)
        assertFailsWith<ClientApiException> {
            ShiftVpsAccessCache.save(prefs, other, manifest, now, feedUpdated = false)
        }
        for (invalid in listOf(
            manifest.copy(deviceId = 8L), manifest.copy(deviceId = null),
            manifest.copy(account = manifest.account.copy(accessActive = false)),
            manifest.copy(account = manifest.account.copy(subscriptionExpiresAt = "2021-01-01T00:00:00Z")),
        )) {
            assertFailsWith<ClientApiException> {
                ShiftVpsAccessCache.save(prefs, owner, invalid, now, feedUpdated = false)
            }
        }
        assertEquals(now - 1, ShiftVpsAccessCache.read(prefs, owner, now)?.verifiedAt)
        assertNull(ShiftVpsAccessCache.read(prefs, other, now))
    }

    @Test
    fun `revocation requires a complete new feed even for the same owner`() {
        val prefs = mutablePreferencesOf()
        ShiftVpsAccessCache.save(prefs, owner, manifest, now, feedUpdated = true)
        ShiftVpsAccessCache.clear(prefs)
        assertNull(ShiftVpsAccessCache.read(prefs, owner, now))
        assertFailsWith<ClientApiException> {
            ShiftVpsAccessCache.save(prefs, owner, manifest, now, feedUpdated = false)
        }
        ShiftVpsAccessCache.save(prefs, other, manifest.copy(deviceId = 8L), now, feedUpdated = true)
        assertEquals(8L, ShiftVpsAccessCache.read(prefs, other, now)?.deviceId)
        assertNull(ShiftVpsAccessCache.read(prefs, owner, now))
    }

    @Test
    fun `manifest validates supplied device id and accepts older responses`() = runTest {
        suspend fun read(device: String) = ShiftVpsApi(object : ClientTransport {
            override suspend fun request(method: String, url: String, token: String?, body: String?) =
                ClientResponse(200, """{"account":{"access_active":true}$device}""")
        }).manifest("fixture")
        assertNull(read("").deviceId)
        assertEquals(7L, read(""","device":{"id":7}""").deviceId)
        for (invalid in listOf("0", "-1", "null", "\"7\"", "true")) {
            assertFailsWith<ClientApiException> { read(""","device":{"id":$invalid}""") }
        }
    }
}
