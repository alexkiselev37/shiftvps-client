package fr.husi.shiftvps

import fr.husi.core.CoreClient
import fr.husi.core.CoreRpcException
import fr.husi.core.urlTestOptions
import fr.husi.bg.buildPluginSpecs
import fr.husi.bg.initPlugins
import fr.husi.database.ProxyEntity
import fr.husi.fmt.ConfigBuildResult
import fr.husi.fmt.buildConfig
import fr.husi.proto.v1.PluginProcessSpec
import io.github.xchacha20_poly1305.kurpc.Status
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.File
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import javax.net.ssl.SSLException

internal enum class ServerProbeFailure(val metricCode: String) {
    Setup("configuration"),
    Configuration("configuration"),
    CoreUnavailable("unknown"),
    Timeout("timeout"),
    Dns("dns"),
    Tls("tls"),
    Permission("permission"),
    InvalidResult("unknown"),
    Unknown("unknown"),
}

internal sealed interface ServerProbeResult {
    data class Success(val latencyMs: Int) : ServerProbeResult
    data class Inconclusive(val reason: ServerProbeFailure) : ServerProbeResult
}

// libcore/urltest dispatches http3 directly to the chosen outbound's UDP dialer.
// Only change the protocol, never the approved hosts, and never retry gaming over ordinary HTTPS.
internal fun transportProbeUrl(url: String, gaming: Boolean): String {
    if (!gaming) return url
    require(url in ShiftVpsPolicy.ALLOWED_PROBE_URLS)
    return url.replaceFirst("https://", "http3://")
}

internal suspend fun probeSelectableProfile(
    core: CoreClient, profile: ProxyEntity, latency: ShiftVpsLatency,
): ServerProbeResult {
    if (!profile.requireBean().isGamingProfile()) return probeManagedProfile(core, profile, latency)
    return probeActivePath(latency.testUrl) { url ->
        probeManagedProfile(core, profile, latency.copy(testUrl = url, timeoutMs = latency.timeoutMs.coerceAtMost(3500)))
    }
}

internal suspend fun probeManagedProfile(
    core: CoreClient, profile: ProxyEntity, latency: ShiftVpsLatency,
): ServerProbeResult {
    val cache = mutableListOf<File>()
    return try {
        val config = withContext(Dispatchers.IO) { buildConfig(profile, forTest = true) }
        val plugins = withContext(Dispatchers.IO) {
            buildPluginSpecs(config.metadata, initPlugins(config.metadata, cache))
        }
        probeServer(core, config, latency, plugins, gaming = profile.requireBean().isGamingProfile())
    } catch (error: Exception) {
        if (error is CancellationException) throw error
        ServerProbeResult.Inconclusive(ServerProbeFailure.Setup)
    } finally { cache.forEach { it.delete() } }
}

internal suspend fun probeServer(
    core: CoreClient,
    config: ConfigBuildResult,
    latency: ShiftVpsLatency,
    plugins: List<PluginProcessSpec>,
    gaming: Boolean = false,
): ServerProbeResult = measureServer {
    core.standaloneUrlTest(
        config.configJson, config.metadata.mainTag, transportProbeUrl(latency.testUrl, gaming),
        latency.timeoutMs, urlTestOptions(false, false), plugins,
    )
}

internal suspend fun probeActiveServer(
    core: CoreClient, latency: ShiftVpsLatency, url: String, gaming: Boolean = false,
): ServerProbeResult =
    measureServer { core.urlTest("", transportProbeUrl(url, gaming), latency.timeoutMs, urlTestOptions(false, false)) }

private suspend fun measureServer(measure: suspend () -> Int): ServerProbeResult = try {
    val measured = measure()
    // The core can complete a successful HTTP request in less than one millisecond.
    if (measured >= 0) ServerProbeResult.Success(measured.coerceAtLeast(1))
    else ServerProbeResult.Inconclusive(ServerProbeFailure.InvalidResult)
} catch (error: Exception) {
    if (error is CancellationException) throw error
    val reason = when (error) {
        is CoreRpcException -> when (error.code) {
            Status.Code.UNAVAILABLE -> ServerProbeFailure.CoreUnavailable
            Status.Code.DEADLINE_EXCEEDED -> ServerProbeFailure.Timeout
            Status.Code.INVALID_ARGUMENT, Status.Code.NOT_FOUND, Status.Code.FAILED_PRECONDITION -> ServerProbeFailure.Configuration
            Status.Code.PERMISSION_DENIED -> ServerProbeFailure.Permission
            else -> classifyProbeDetail(error.message.orEmpty())
        }
        is SocketTimeoutException -> ServerProbeFailure.Timeout
        is UnknownHostException -> ServerProbeFailure.Dns
        is SSLException -> ServerProbeFailure.Tls
        is SecurityException -> ServerProbeFailure.Permission
        else -> ServerProbeFailure.Unknown
    }
    ServerProbeResult.Inconclusive(reason)
}

private fun classifyProbeDetail(message: String): ServerProbeFailure {
    val detail = message.lowercase()
    return when {
        "no such host" in detail || "dns:" in detail -> ServerProbeFailure.Dns
        "x509:" in detail || "tls handshake" in detail && "timeout" !in detail -> ServerProbeFailure.Tls
        "timeout" in detail || "deadline exceeded" in detail -> ServerProbeFailure.Timeout
        "instance context not available" in detail || "outbound manager not available" in detail -> ServerProbeFailure.Configuration
        else -> ServerProbeFailure.Unknown
    }
}
