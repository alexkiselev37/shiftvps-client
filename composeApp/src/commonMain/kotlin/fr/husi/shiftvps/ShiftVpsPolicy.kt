@file:Suppress("UNCHECKED_CAST")

package fr.husi.shiftvps

import fr.husi.Key
import fr.husi.database.DataStore
import fr.husi.database.ProxyEntity
import fr.husi.database.preference.string
import fr.husi.fmt.parseBoxUot
import fr.husi.ktx.JSONMap
import fr.husi.platform.Platform
import fr.husi.platform.PlatformInfo

internal const val MANAGED_DIRECT_TAG = "shiftvps-direct"
internal const val MANAGED_DNS_TAG = "shiftvps-system-dns"
internal const val SHIFT_VPS_MANAGED_GROUP = "ShiftVPS managed"
private const val LEGACY_FAKE_IPV4_RANGE = "198.51.100.0/24"
private const val MANAGED_FAKE_IPV4_RANGE = "198.18.0.0/15"
internal val MANAGED_DIRECT_SUFFIXES = listOf("ru", "xn--p1ai")
// Keep first-party assets on the same connection as the corresponding .ru page.
private val managedServiceSuffixes = MANAGED_DIRECT_SUFFIXES + listOf(
    "yastatic.net", "yandex.net", "avito.st", "detmir.st", "gismeteo.st", "kpcdn.net",
)
// Match individual origins on shared storage and international services, never their parent domains.
private val managedResourceHosts = listOf(
    "static.aviasales.com", "images.restream-media.net", "promoimages.hb.bizmrg.com",
    "autoru-public.storage.yandexcloud.net", "img-dostavka.storage.yandexcloud.net",
)
private val yandexHosts = listOf("yandex.ru", "www.yandex.ru", "ya.ru")
private val managedNamedHosts = yandexHosts + managedResourceHosts + listOf(
    "mail.yandex.ru", "360.yandex.ru", "id.yandex.ru", "passport.yandex.ru", "disk.yandex.ru",
    "yastatic.net", "maps.yastatic.net", "avatars.mds.yandex.net",
)
private val vkDirectSuffixes = listOf("vk.com", "vk.me", "userapi.com")
private val fcmHosts = listOf("mtalk.google.com", "mtalk4.google.com") + (1..8).map { "alt$it-mtalk.google.com" }
private val apnsNetworks = listOf("17.249.0.0/16", "17.252.0.0/16", "17.57.144.0/22", "17.188.128.0/18",
    "17.188.20.0/23", "2620:149:a44::/48", "2403:300:a42::/48", "2403:300:a51::/48", "2a01:b740:a42::/48")

internal val managedAndroidRoutingSnapshot
    get() = DataStore.configurationStore.string(MANAGED_ANDROID_ROUTING_KEY)

internal suspend fun storeManagedAndroidRouting(profile: ProxyEntity, policy: ShiftVpsPolicy) {
    require(profile.id > 0 && profile.groupId > 0)
    val snapshot = ManagedAndroidRoutingSnapshot(profile.id, profile.groupId,
        validatedManagedAndroidPackages(policy.routing.directAndroidPackages))
    managedAndroidRoutingSnapshot.set(clientJson.encodeToString(ManagedAndroidRoutingSnapshot.serializer(), snapshot))
}

internal suspend fun applyManagedPolicy(policy: ShiftVpsPolicy) {
    policy.validated()
    DataStore.serviceMode.set(Key.MODE_VPN)
    DataStore.directDns.set("local")
    DataStore.remoteDns.set(when (policy.dns.proxy) {
        "cloudflare" -> "https://cloudflare-dns.com/dns-query"
        else -> "https://dns.quad9.net/dns-query"
    })
    DataStore.domainStrategyForServer.set(policy.dns.strategy)
    DataStore.domainStrategyForDirect.set(policy.dns.strategy)
    DataStore.enableFakeDns.set(true)
    DataStore.fakeDNSForAll.set(true)
    DataStore.allowAccess.set(false)
    DataStore.connectionTestURL.set(policy.latency.testUrl)
    DataStore.connectionTestTimeout.set(policy.latency.timeoutMs)
    DataStore.connectionTestConcurrent.set(policy.latency.concurrency)
    DataStore.disableTcpKeepAlive.set(false)
    DataStore.mtu.set(1500)
}

/** Apply the product's routing policy after merging. Return the effective managed FakeIP IPv4 route for Android. */
fun enforceManagedRouting(
    options: JSONMap,
    platform: Platform = PlatformInfo.platform,
    managedProfile: Boolean = false,
    gaming: Boolean = false,
): String? {
    val tunnelGames = managedProfile && gaming
    val route = (options["route"] as? Map<String, Any?>)?.toMutableMap() ?: mutableMapOf()
    val dns = (options["dns"] as? Map<String, Any?>)?.toMutableMap() ?: mutableMapOf()
    val routeTag = (route["final"] as? String)?.takeIf { it.isNotBlank() }
    val dnsTag = (dns["final"] as? String)?.takeIf { it.isNotBlank() }
    if (tunnelGames) {
        // A bad merge must not silently send a gaming session or its DNS directly.
        fun selected(entries: Any?, tag: String?) = (entries as? List<*>)?.singleOrNull {
            it is Map<*, *> && it["tag"] == tag
        } as? Map<*, *>
        val outbound = selected(options["outbounds"], routeTag)
        require(routeTag != null && routeTag != MANAGED_DIRECT_TAG && routeTag != "direct" &&
            outbound != null && outbound["type"] == "naive" && parseBoxUot(outbound["udp_over_tcp"])
        ) { "Gaming requires one Naive outbound with UDP over TCP" }
        val resolver = selected(dns["servers"], dnsTag)
        require(dnsTag != null && dnsTag !in setOf(MANAGED_DNS_TAG, "dns-local", "dns-direct", "local", "direct") &&
            resolver != null && resolver["type"] in setOf("https", "h3", "tls", "quic", "tcp", "udp") &&
            resolver["detour"] == routeTag
        ) { "Gaming requires one remote DNS server through the selected tunnel" }
    }
    val rules = (route["rules"] as? List<Any?>).orEmpty().toMutableList()
    val directSuffixes = if (managedProfile) managedServiceSuffixes else MANAGED_DIRECT_SUFFIXES
    val knownSuffixes = listOf(listOf("ru"), MANAGED_DIRECT_SUFFIXES, managedServiceSuffixes)
    val guard = linkedMapOf<String, Any?>("domain_suffix" to directSuffixes, "action" to "route", "outbound" to MANAGED_DIRECT_TAG)
    val suffixGuards = knownSuffixes.map { guard + ("domain_suffix" to it) }
    val sshGuard = linkedMapOf<String, Any?>("network" to listOf("tcp"), "port" to listOf(22), "action" to "route", "outbound" to MANAGED_DIRECT_TAG)
    val serviceSuffixes = when (platform) {
        Platform.MacOs -> vkDirectSuffixes + "push.apple.com"
        Platform.Windows -> vkDirectSuffixes + "notify.windows.com"
        else -> vkDirectSuffixes
    }
    val servicePaths = when (platform) {
        Platform.Windows -> listOf(
            """(?i)(?:^|[\\/])Yandex[\\/]YandexBrowser[\\/]Application[\\/]browser\.exe$""",
            """(?i)(?:^|[\\/])MAX[\\/](?:max\.exe|crashpad_handler\.exe|max-service[\\/](?:max-service|crashpad_handler)\.exe)$""",
        )
        Platform.MacOs -> listOf(
            """(?:^|/)Yandex\.app/Contents/(?:MacOS/|Frameworks/)""",
            """(?:^|/)Max\.app/Contents/(?:MacOS/|Frameworks/)""",
        )
        Platform.Linux -> listOf("""^/opt/yandex/browser/yandex_browser$""", """^/usr/share/max/""")
        Platform.Android -> emptyList()
    }
    val gamePaths = gamingProcessPaths(platform)
    val gameNames = gamingProcessNames(platform)
    fun extraDirectRules(forDns: Boolean, includeGames: Boolean) = buildList<Map<String, Any?>> {
        val direct = if (forDns) mapOf("action" to "route", "server" to MANAGED_DNS_TAG)
            else mapOf("action" to "route", "outbound" to MANAGED_DIRECT_TAG)
        val suffixes = if (includeGames) gamingDirectSuffixes + serviceSuffixes else serviceSuffixes
        val paths = if (includeGames) gamePaths + servicePaths else servicePaths
        add(direct + ("domain_suffix" to suffixes))
        if (platform == Platform.Android && forDns) add(direct + ("domain" to fcmHosts))
        if (platform == Platform.Android && !forDns) {
            val pushPorts = listOf(5228, 5229, 5230)
            add(direct + mapOf("domain" to fcmHosts, "network" to listOf("tcp"), "port" to (pushPorts + 443)))
            add(direct + mapOf("package_name" to listOf("com.google.android.gms"), "network" to listOf("tcp"), "port" to pushPorts))
        }
        if (platform == Platform.MacOs && !forDns) {
            add(direct + mapOf("ip_cidr" to apnsNetworks, "network" to listOf("tcp"), "port" to listOf(443, 5223)))
        }
        if (paths.isNotEmpty()) add(direct + ("process_path_regex" to paths))
        if (includeGames && gameNames.isNotEmpty()) add(direct + ("process_name" to gameNames))
    }
    val riotSelectors = buildList<Map<String, Any?>> {
        add(mapOf("domain_suffix" to riotTunnelSuffixes))
        val paths = riotTunnelProcessPaths(platform)
        if (paths.isNotEmpty()) add(mapOf("process_path_regex" to paths))
    }
    val gameSelectors = buildList<Map<String, Any?>> {
        add(mapOf("domain_suffix" to gamingDirectSuffixes.filterNot { domain ->
            MANAGED_DIRECT_SUFFIXES.any { domain == it || domain.endsWith(".$it") }
        }))
        if (gamePaths.isNotEmpty()) add(mapOf("process_path_regex" to gamePaths))
        if (gameNames.isNotEmpty()) add(mapOf("process_name" to gameNames))
        if (platform == Platform.Android) add(mapOf("package_name" to gamingAndroidPackages.toList()))
    }
    // Replace only our generated rules, including the other mode when reusing the options map.
    // Keep service and push exceptions ahead of any game process or package in gaming mode.
    fun modeRules(
        target: MutableList<Any?>,
        forDns: Boolean,
        tunnel: (List<Map<String, Any?>>, String) -> List<Map<String, Any?>>,
    ): List<Map<String, Any?>> {
        val directGames = extraDirectRules(forDns, includeGames = true)
        val directServices = extraDirectRules(forDns, includeGames = false)
        val allGames = riotSelectors + gameSelectors
        // The selected server may have changed since the previous application.
        val previousTag = target.firstNotNullOfOrNull { rule ->
            if (rule is Map<*, *> && rule["domain_suffix"] == riotTunnelSuffixes &&
                rule["action"] == "route" && "query_type" !in rule
            ) rule[if (forDns) "server" else "outbound"] as? String else null
        }
        // A standalone user rule may match one selector. Only consume a full generated set.
        val previous = when {
            target.containsAll(directGames) -> directGames + previousTag?.let { tunnel(riotSelectors, it) }.orEmpty()
            previousTag != null -> directServices + tunnel(allGames, previousTag)
            else -> emptyList()
        }
        if (target.containsAll(previous)) previous.forEach { target.remove(it) }
        val tag = (if (forDns) dnsTag else routeTag) ?: return directGames
        return if (tunnelGames) directServices + tunnel(allGames, tag) else tunnel(riotSelectors, tag) + directGames
    }
    val extraRoutes = modeRules(rules, forDns = false) { selectors, tag ->
        selectors.map { it + mapOf("action" to "route", "outbound" to tag) }
    }
    val sniff = mapOf("action" to "sniff")
    val namedGuards = managedNamedHosts.map { name ->
        // Cached browser IPs must be resolved again on the underlying network, not dialed as fixed IPv6.
        linkedMapOf<String, Any?>("domain" to listOf(name), "action" to "route", "outbound" to MANAGED_DIRECT_TAG, "override_address" to name)
    }
    val namedDirect = if (managedProfile) namedGuards else namedGuards.take(yandexHosts.size)
    rules.removeAll { it == sniff || it in suffixGuards || it == sshGuard || it in namedGuards }
    rules.add(0, sniff)
    val firstRoutingRule = rules.indexOfFirst { item ->
        val action = (item as? Map<*, *>)?.get("action")
        action !in setOf("sniff", "hijack-dns", "route-options", "resolve")
    }.let { if (it < 0) rules.size else it }
    rules.addAll(firstRoutingRule, namedDirect + listOf(guard, sshGuard) + extraRoutes)
    route["rules"] = rules
    options["route"] = route

    val dnsServers = (dns["servers"] as? List<Any?>).orEmpty().toMutableList()
    dnsServers.removeAll { (it as? Map<*, *>)?.get("tag") == MANAGED_DNS_TAG }
    val hasTun = (options["inbounds"] as? List<*>)?.any { (it as? Map<*, *>)?.get("type") == "tun" } == true
    val fakeServer = dnsServers.mapNotNull { it as? Map<*, *> }.filter {
        it["type"] == "fakeip" && (it["tag"] as? String)?.isNotBlank() == true
    }.let { servers -> servers.firstOrNull { it["tag"] == "dns-fake" } ?: servers.firstOrNull() }
    val effectiveFakeServer = when {
        !hasTun -> null
        fakeServer == null -> {
            var tag = "shiftvps-fake-dns"
            while (dnsServers.any { (it as? Map<*, *>)?.get("tag") == tag }) tag += "_"
            val ipv4 = if (managedProfile) MANAGED_FAKE_IPV4_RANGE else LEGACY_FAKE_IPV4_RANGE
            linkedMapOf("type" to "fakeip", "tag" to tag, "inet4_range" to ipv4, "inet6_range" to "2001:2::/48")
                .also { dnsServers.add(it) }
        }
        managedProfile && fakeServer["inet4_range"] == LEGACY_FAKE_IPV4_RANGE -> {
            // The old range reuses a cached address after just 253 distinct names.
            (fakeServer + ("inet4_range" to MANAGED_FAKE_IPV4_RANGE)).also { dnsServers[dnsServers.indexOf(fakeServer)] = it }
        }
        else -> fakeServer
    }
    val fakeTag = effectiveFakeServer?.get("tag") as? String
    dnsServers.add(linkedMapOf("type" to "local", "tag" to MANAGED_DNS_TAG))
    val dnsRules = (dns["rules"] as? List<Any?>).orEmpty().toMutableList()
    fun localDns(selector: Map<String, Any?>) = buildList<Map<String, Any?>> {
        // FakeIP preserves the domain for dialing; the direct outbound performs the real system lookup.
        if (fakeTag != null) add(selector + mapOf("inbound" to listOf("tun-in"),
            "query_type" to listOf("A", "AAAA"), "action" to "route", "server" to fakeTag, "disable_cache" to true))
        add(selector + mapOf("action" to "route", "server" to MANAGED_DNS_TAG))
    }
    val resourceDns = localDns(mapOf("domain" to managedResourceHosts))
    val suffixDns = knownSuffixes.associateWith { localDns(mapOf("domain_suffix" to it)) }
    val previousDirectDns = suffixDns.values.flatten() + resourceDns
    dnsRules.removeAll { it in previousDirectDns }
    val directDns = suffixDns.getValue(directSuffixes) + if (managedProfile) resourceDns else emptyList()
    val extraDns = modeRules(dnsRules, forDns = true) { selectors, tag ->
        buildList {
            if (fakeTag != null) for (selector in selectors) {
                add(selector + mapOf("inbound" to listOf("tun-in"), "query_type" to listOf("A", "AAAA"),
                    "action" to "route", "server" to fakeTag, "disable_cache" to true))
            }
            for (selector in selectors) add(selector + mapOf("action" to "route", "server" to tag))
        }
    }
    dnsRules.addAll(0, directDns + extraDns)
    dns["servers"] = dnsServers
    dns["rules"] = dnsRules
    dns["reverse_mapping"] = true
    options["dns"] = dns

    val outbounds = (options["outbounds"] as? List<Any?>).orEmpty().toMutableList()
    outbounds.removeAll { (it as? Map<*, *>)?.get("tag") == MANAGED_DIRECT_TAG }
    outbounds.add(linkedMapOf("type" to "direct", "tag" to MANAGED_DIRECT_TAG,
        "domain_resolver" to linkedMapOf("server" to MANAGED_DNS_TAG, "strategy" to "prefer_ipv4")))
    options["outbounds"] = outbounds
    return if (managedProfile) effectiveFakeServer?.get("inet4_range") as? String else null
}
