package fr.husi.shiftvps

import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import okio.ByteString.Companion.toByteString
import java.security.KeyPairGenerator
import java.security.Signature
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AndroidUpdateOfferTest {
    @Test
    fun `restart restores the signed offer without another automatic request`() {
        val restored = assertNotNull(restore(signedOffer))
        assertEquals(2, restored.versionCode)
        assertEquals("0.1.1", restored.version)
        assertEquals("arm64-v8a", restored.abi)
        assertFalse(androidUpdateCheckDue(now, now - 60_000, 0, missingOffer = false))
        assertTrue(androidUpdateCheckDue(now, now - ANDROID_UPDATE_CHECK_INTERVAL_MS, 0, missingOffer = false))
    }

    @Test
    fun `installed incompatible stale or tampered offers cannot return after restart`() {
        assertNull(restore(signedOffer, installedVersion = 2))
        assertNull(restore(signedOffer, installedVersion = 3))
        assertNull(restore(signedOffer, highestSeen = 3))
        assertNull(restore(signedOffer, supportedAbis = listOf("x86")))
        val envelope = Json.decodeFromString<SignedUpdateEnvelope>(signedOffer)
        val tampered = envelope.copy(signature = ByteArray(256).toByteString().base64())
        assertNull(restore(Json.encodeToString(tampered)))
    }

    @Test
    fun `legacy or unreadable cache allows recovery but repeated resumes respect a failed attempt`() {
        assertNull(restore(null))
        assertNull(restore("broken"))
        val recentCheck = now - 60_000
        assertTrue(androidUpdateCheckDue(now, recentCheck, 0, missingOffer = true))
        assertFalse(androidUpdateCheckDue(now, recentCheck, now - 1_000, missingOffer = true))
        assertFalse(androidUpdateCheckDue(now, 0, now - 1_000, missingOffer = false))
        assertTrue(androidUpdateCheckDue(now + 15 * 60_000, recentCheck, now, missingOffer = true))
    }

    private fun restore(
        envelope: String?,
        installedVersion: Long = 1,
        highestSeen: Long = 2,
        supportedAbis: List<String> = listOf("arm64-v8a"),
    ) = restoreAndroidUpdateOffer(envelope, keys.public.encoded.toByteString().base64(), installedVersion,
        highestSeen, supportedAbis)

    companion object {
        private const val now = 100_000_000L
        private val keys by lazy { KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair() }
        private val signedOffer by lazy {
            val artifact = AndroidUpdateArtifact("https://shiftvps.ru/downloads/shiftvps-0.1.1.apk", "a".repeat(64), 100)
            val manifest = AndroidUpdateManifest(1, "stable", 2, "0.1.1", mapOf("android-arm64-v8a" to artifact))
            val payload = Json.encodeToString(manifest).toByteArray()
            val signature = Signature.getInstance("SHA256withRSA").run {
                initSign(keys.private)
                update(payload)
                sign()
            }
            Json.encodeToString(SignedUpdateEnvelope(payload.toByteString().base64(), signature.toByteString().base64()))
        }
    }
}
