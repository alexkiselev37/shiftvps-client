package fr.husi.shiftvps

internal const val ANDROID_UPDATE_CHECK_INTERVAL_MS = 6L * 60 * 60 * 1000
private const val AUTOMATIC_RETRY_INTERVAL_MS = 15L * 60 * 1000

internal fun androidUpdateCheckDue(now: Long, checkedAt: Long, attemptedAt: Long, missingOffer: Boolean): Boolean {
    if (attemptedAt > 0 && now - attemptedAt in 0 until AUTOMATIC_RETRY_INTERVAL_MS) return false
    return missingOffer || checkedAt <= 0 || now - checkedAt !in 0 until ANDROID_UPDATE_CHECK_INTERVAL_MS
}

/** Revalidate the original signed response against this installation before displaying a cached offer. */
internal fun restoreAndroidUpdateOffer(
    envelope: String?,
    publicKey: String,
    installedVersion: Long,
    highestSeen: Long,
    supportedAbis: List<String>,
): VerifiedAndroidUpdate? {
    if (envelope == null || highestSeen <= installedVersion) return null
    return try {
        SignedAndroidUpdateVerifier(publicKey).verify(envelope, installedVersion, supportedAbis, highestSeen)
            ?.takeIf { it.versionCode.toLong() == highestSeen }
    } catch (_: Exception) {
        null
    }
}
