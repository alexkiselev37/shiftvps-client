package fr.husi.shiftvps

import fr.husi.fmt.SingBoxOptions
import fr.husi.fmt.toKxs
import fr.husi.ktx.JSONMap
import fr.husi.ktx.asKxsMap
import fr.husi.platform.Platform
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ShiftVpsGamingRoutingTest {
    private fun naiveOutbound(tag: String = "proxy", uot: Any? = true): JSONMap = mutableMapOf(
        "tag" to tag, "type" to "naive", "udp_over_tcp" to uot,
    )

    private fun remoteDns(target: String = "proxy") = mapOf(
        "tag" to "$target-dns", "type" to "https", "detour" to target, "server" to "dns.quad9.net",
    )

    private fun options(platform: Platform): JSONMap = mutableMapOf<String, Any?>(
        "outbounds" to listOf(naiveOutbound()),
        "route" to mapOf("rules" to listOf(mapOf("action" to "route", "outbound" to "proxy")), "final" to "proxy"),
        "dns" to mapOf("rules" to listOf(mapOf("server" to "dns-fake")), "final" to "proxy-dns",
            "servers" to listOf(remoteDns())),
    ).also { enforceManagedRouting(it, platform) }

    private fun rules(options: JSONMap, section: String) =
        ((options[section] as Map<*, *>)["rules"] as List<*>).map { it as Map<*, *> }

    private fun matchesApp(rule: Map<*, *>, path: String): Boolean {
        val name = path.substringAfterLast('/').substringAfterLast('\\')
        return (rule["process_name"] as? List<*>)?.contains(name) == true ||
            (rule["process_path_regex"] as? List<*>)?.any { Regex(it as String).containsMatchIn(path) } == true
    }

    @Test
    fun `competitive games and launchers use direct TCP UDP and DNS including custom libraries`() {
        val examples = mapOf(
            Platform.Windows to listOf(
                "D:\\Library\\steamapps\\common\\dota 2 beta\\game\\bin\\win64\\dota2.exe",
                "E:/SteamLibrary/steamapps/common/Counter-Strike Global Offensive/game/bin/win64/cs2.exe",
                "Z:/Custom/CS2.EXE", "Z:/Custom/dota2.exe", "Z:/Custom/steam.exe",
                "Z:/Custom/EpicGamesLauncher.exe", "D:/Riot Games/League of Legends/Game/League of Legends.exe",
                "D:/Games/r5apex.exe", "D:/Games/TslGame.exe", "D:/Games/RocketLeague.exe",
                "D:/Games/Battle.net.exe", "D:/Games/EADesktop.exe", "D:/Games/UbisoftConnect.exe",
                "D:/Games/GalaxyClient.exe", "D:/Games/steamapps/common/New Game/unknown-game.exe",
            ),
            Platform.MacOs to listOf(
                "/Applications/Steam.app/Contents/MacOS/steam_osx",
                "/Volumes/Games/steamapps/common/dota 2 beta/game/dota.sh",
                "/Applications/Epic Games Launcher.app/Contents/MacOS/EpicGamesLauncher-Mac-Shipping",
            ),
            Platform.Linux to listOf("/usr/bin/steam", "/games/steamapps/common/Counter-Strike Global Offensive/game/bin/linuxsteamrt64/cs2"),
        )
        for ((platform, paths) in examples) {
            val config = options(platform)
            for (path in paths) {
                val route = rules(config, "route").firstOrNull { matchesApp(it, path) }
                assertEquals(MANAGED_DIRECT_TAG, route?.get("outbound"), path)
                assertFalse("network" in route.orEmpty() || "port" in route.orEmpty(), path)
                assertTrue(rules(config, "dns").any { matchesApp(it, path) && it["server"] == MANAGED_DNS_TAG }, path)
            }
            assertEquals("proxy", rules(config, "route").last()["outbound"])
            enforceManagedRouting(config, platform, managedProfile = true, gaming = true)
            for (path in paths) {
                val routes = rules(config, "route").filter { matchesApp(it, path) }
                assertTrue(routes.isNotEmpty(), path)
                assertTrue(routes.all { it["outbound"] == "proxy" && "network" !in it && "port" !in it }, path)
                val dns = rules(config, "dns").filter { matchesApp(it, path) }
                assertTrue(dns.isNotEmpty() && dns.all { it["server"] == "proxy-dns" }, path)
            }
        }
    }

    @Test
    fun `gaming mode is managed only and switches both ways without consuming custom rules`() {
        for (platform in listOf(Platform.Windows, Platform.MacOs, Platform.Linux, Platform.Android)) {
            val customRoute = mapOf("domain_suffix" to listOf("steampowered.com"), "outbound" to "direct")
            val customDns = mapOf("domain_suffix" to listOf("ru"), "inbound" to listOf("tun-in"),
                "query_type" to listOf("A", "AAAA"), "action" to "route", "server" to "other")
            val config: JSONMap = mutableMapOf(
                "inbounds" to listOf(mapOf("type" to "tun", "tag" to "tun-in")),
                "outbounds" to listOf(naiveOutbound()),
                "route" to mapOf("final" to "proxy", "rules" to listOf(customRoute)),
                "dns" to mapOf("final" to "proxy-dns", "rules" to listOf(customDns),
                    "servers" to listOf(remoteDns())),
            )
            enforceManagedRouting(config, platform)
            val unmanaged = config.toString()
            enforceManagedRouting(config, platform, gaming = true)
            assertEquals(unmanaged, config.toString())
            enforceManagedRouting(config, platform, managedProfile = true)
            val ordinary = config.toString()
            enforceManagedRouting(config, platform, managedProfile = true, gaming = true)
            val gaming = config.toString()
            enforceManagedRouting(config, platform, managedProfile = true, gaming = true)
            assertEquals(gaming, config.toString())
            val routes = rules(config, "route")
            val dns = rules(config, "dns")
            assertEquals(customRoute, routes.last())
            assertEquals(customDns, dns.last())
            for (domain in gamingDirectSuffixes + riotTunnelSuffixes) {
                fun match(rule: Map<*, *>) = (rule["domain_suffix"] as? List<*>)?.any {
                    domain == it || domain.endsWith(".$it")
                } == true
                val direct = domain.endsWith(".ru")
                assertEquals(if (direct) MANAGED_DIRECT_TAG else "proxy", routes.first(::match)["outbound"], domain)
                val queries = dns.filter(::match)
                assertEquals("shiftvps-fake-dns", queries.first()["server"], domain)
                assertEquals(listOf("A", "AAAA"), queries.first()["query_type"], domain)
                assertEquals(if (direct) MANAGED_DNS_TAG else "proxy-dns", queries[1]["server"], domain)
            }
            enforceManagedRouting(config, platform, managedProfile = true)
            assertEquals(ordinary, config.toString())
        }
    }

    @Test
    fun `switching game mode after changing servers removes obsolete route and DNS targets`() {
        val config: JSONMap = mutableMapOf(
            "route" to mapOf("final" to "first"),
            "dns" to mapOf("final" to "first-dns"),
        )
        enforceManagedRouting(config, Platform.Windows, managedProfile = true)
        for ((target, gaming) in listOf("second" to true, "third" to false)) {
            config["outbounds"] = listOf(naiveOutbound(target))
            config["route"] = mapOf("final" to target, "rules" to rules(config, "route"))
            config["dns"] = mapOf("final" to "$target-dns", "rules" to rules(config, "dns"),
                "servers" to listOf(remoteDns(target)))
            enforceManagedRouting(config, Platform.Windows, managedProfile = true, gaming = gaming)
            val routes = rules(config, "route").filter { matchesApp(it, "D:/Games/cs2.exe") }
            val dns = rules(config, "dns").filter { matchesApp(it, "D:/Games/cs2.exe") }
            assertEquals(setOf(if (gaming) target else MANAGED_DIRECT_TAG), routes.map { it["outbound"] }.toSet())
            assertEquals(setOf(if (gaming) "$target-dns" else MANAGED_DNS_TAG), dns.map { it["server"] }.toSet())
            assertEquals(target, rules(config, "route").single { it["domain_suffix"] == riotTunnelSuffixes }["outbound"])
        }
    }

    @Test
    fun `gaming tunnels Android packages and keeps system and service exceptions ahead of games`() {
        for (platform in listOf(Platform.Windows, Platform.MacOs, Platform.Linux, Platform.Android)) {
            val config = options(platform)
            enforceManagedRouting(config, platform, managedProfile = true, gaming = true)
            val routes = rules(config, "route")
            val dns = rules(config, "dns")
            for (section in listOf(routes, dns)) {
                val key = if (section === routes) "outbound" else "server"
                val direct = if (section === routes) MANAGED_DIRECT_TAG else MANAGED_DNS_TAG
                val beforeGames = section.filter { key in it }.takeWhile { it[key] == direct }
                val suffixes = beforeGames.flatMap { (it["domain_suffix"] as? List<*>).orEmpty() }
                assertTrue(listOf("ru", "xn--p1ai", "vk.com", "yastatic.net").all { it in suffixes })
                when (platform) {
                    Platform.Android -> {
                        assertTrue(beforeGames.any { (it["domain"] as? List<*>)?.contains("mtalk.google.com") == true })
                        val game = section.single { it["package_name"] == gamingAndroidPackages.toList() }
                        assertEquals(if (section === routes) "proxy" else "proxy-dns", game[key])
                        assertFalse("network" in game || "port" in game)
                    }
                    Platform.Windows -> {
                        assertTrue("notify.windows.com" in suffixes)
                        assertTrue(beforeGames.any { matchesApp(it, "C:/Program Files/MAX/max.exe") })
                    }
                    Platform.MacOs -> assertTrue("push.apple.com" in suffixes)
                    Platform.Linux -> assertTrue(beforeGames.any { matchesApp(it, "/opt/yandex/browser/yandex_browser") })
                }
            }
            assertTrue(routes.takeWhile { it["outbound"] != "proxy" }.any {
                it["network"] == listOf("tcp") && it["port"] == listOf(22) && it["outbound"] == MANAGED_DIRECT_TAG
            })
        }
    }

    @Test
    fun `gaming accepts the serialized managed Naive and remote HTTPS DNS path`() {
        for (uot in listOf(true, SingBoxOptions.UDPOverTCPOptions().apply { enabled = true }.asKxsMap())) {
            val config = SingBoxOptions.MyOptions().apply {
                route = SingBoxOptions.MyRouteOptions().apply { final_ = "proxy" }
                outbounds = mutableListOf(naiveOutbound(uot = uot), naiveOutbound("unselected", false))
                dns = SingBoxOptions.MyDNSOptions().apply {
                    final_ = "dns-remote"
                    servers = mutableListOf(
                        SingBoxOptions.NewDNSServerOptions_RemoteHTTPSDNSServerOptions().apply {
                            type = "https"
                            server = "dns.quad9.net"
                            tag = "dns-remote"
                            detour = "proxy"
                        },
                        SingBoxOptions.NewDNSServerOptions_LocalDNSServerOptions().apply {
                            type = "local"
                            tag = "dns-local"
                        },
                    )
                }
            }.toKxs().asKxsMap()
            enforceManagedRouting(config, Platform.Windows, managedProfile = true, gaming = true)
            assertEquals("proxy", rules(config, "route").first { matchesApp(it, "D:/Games/cs2.exe") }["outbound"])
            assertEquals("dns-remote", rules(config, "dns").first { matchesApp(it, "D:/Games/cs2.exe") }["server"])
        }
    }

    @Test
    fun `gaming refuses missing ambiguous or direct defaults before changing the options`() {
        fun candidate(
            outbounds: List<*> = listOf(naiveOutbound()),
            servers: List<*> = listOf(remoteDns()),
            routeTag: String? = "proxy",
            dnsTag: String? = "proxy-dns",
        ): JSONMap = mutableMapOf(
            "outbounds" to outbounds,
            "route" to mapOf("final" to routeTag),
            "dns" to mapOf("final" to dnsTag, "servers" to servers),
        )
        for (config in listOf(
            candidate(routeTag = null), candidate(dnsTag = null),
            candidate(routeTag = "direct", outbounds = listOf(naiveOutbound("direct")),
                servers = listOf(remoteDns() + ("detour" to "direct"))),
            candidate(dnsTag = MANAGED_DNS_TAG, servers = listOf(remoteDns() + ("tag" to MANAGED_DNS_TAG))),
            candidate(outbounds = emptyList<Any>()),
            candidate(outbounds = listOf(naiveOutbound("other"))),
            candidate(outbounds = listOf(naiveOutbound(), naiveOutbound())),
            candidate(outbounds = listOf(naiveOutbound(), mapOf("type" to "direct", "tag" to "proxy"))),
            candidate(outbounds = listOf(naiveOutbound() + ("type" to "socks"))),
            candidate(outbounds = listOf(naiveOutbound() - "udp_over_tcp")),
            candidate(outbounds = listOf(naiveOutbound(uot = false))),
            candidate(outbounds = listOf(naiveOutbound(uot = "true"))),
            candidate(outbounds = listOf(naiveOutbound(uot = mapOf("enabled" to false)))),
            candidate(servers = emptyList<Any>()),
            candidate(servers = listOf(remoteDns("other"))),
            candidate(servers = listOf(remoteDns(), remoteDns())),
            candidate(servers = listOf(remoteDns(), remoteDns() + ("type" to "local"))),
            candidate(servers = listOf(remoteDns() + ("type" to "local"))),
            candidate(servers = listOf(remoteDns() + ("type" to "fakeip"))),
            candidate(servers = listOf(remoteDns() - "detour")),
            candidate(servers = listOf(remoteDns() + ("detour" to "direct"))),
            candidate(servers = listOf(remoteDns() + ("detour" to "other"))),
        )) {
            val before = config.toString()
            assertFailsWith<IllegalArgumentException> {
                enforceManagedRouting(config, Platform.Windows, managedProfile = true, gaming = true)
            }
            assertEquals(before, config.toString())
            enforceManagedRouting(config, Platform.Windows, managedProfile = true)
            assertEquals(MANAGED_DIRECT_TAG, rules(config, "route").first { matchesApp(it, "D:/Games/cs2.exe") }["outbound"])
        }
    }

    @Test
    fun `game routing never excludes generic browsers Java or shared CDN providers`() {
        val config = options(Platform.Windows)
        for (path in listOf("C:/Chrome/chrome.exe", "C:/Java/bin/javaw.exe", "C:/Other/launcher.exe", "C:/Windows/System32/svchost.exe")) {
            assertFalse(rules(config, "route").any { matchesApp(it, path) }, path)
        }
        val suffixes = rules(config, "route").flatMap { (it["domain_suffix"] as? List<*>).orEmpty() }
        assertTrue("steampowered.com" in suffixes && "steamcontent.com" in suffixes)
        assertTrue("epicgames.com" in suffixes)
        assertFalse(listOf("com", "amazonaws.com", "akamai.net", "cloudfront.net", "microsoft.com", "google.com").any { it in suffixes })
    }

    @Test
    fun `Valorant and its shared Riot launcher take the tunnel before generic game library rules`() {
        val config = options(Platform.Windows)
        for (path in listOf(
            "D:/Riot Games/VALORANT/live/ShooterGame/Binaries/Win64/VALORANT-Win64-Shipping.exe",
            "D:/Riot Games/Riot Client/RiotClientServices.exe",
            "C:/Games/VALORANT.EXE",
            "E:/steamapps/common/Custom/RiotClientUxRender.exe",
            "E:/steamapps/common/Riot Games/VALORANT/live/helper.exe",
            "C:/Program Files/Riot Vanguard/vgc.exe",
        )) {
            val route = rules(config, "route").firstOrNull { matchesApp(it, path) }
            val dns = rules(config, "dns").firstOrNull { matchesApp(it, path) }
            assertEquals("proxy", route?.get("outbound"), path)
            assertFalse("network" in route.orEmpty() || "port" in route.orEmpty(), path)
            assertEquals("proxy-dns", dns?.get("server"), path)
        }
        for (domain in listOf("auth.riotgames.com", "cdn.riotcdn.net", "riotgames.net", "pvp.net", "playvalorant.com")) {
            fun matchesDomain(rule: Map<*, *>): Boolean = (rule["domain_suffix"] as? List<*>)?.any {
                domain == it || domain.endsWith(".$it")
            } == true
            assertEquals("proxy", rules(config, "route").firstOrNull(::matchesDomain)?.get("outbound"), domain)
            assertEquals("proxy-dns", rules(config, "dns").firstOrNull(::matchesDomain)?.get("server"), domain)
            assertFalse(rules(config, "route").any { it["outbound"] == MANAGED_DIRECT_TAG && matchesDomain(it) }, domain)
        }
    }

    @Test
    fun `Valorant TUN address queries preserve FakeIP and other DNS uses selected remote server`() {
        val config: JSONMap = mutableMapOf(
            "inbounds" to listOf(mapOf("type" to "tun", "tag" to "tun-in")),
            "route" to mapOf("final" to "selected-server"),
            "dns" to mapOf("servers" to listOf(mapOf("type" to "fakeip", "tag" to "existing-fake")),
                "final" to "remote-dns"),
        )
        enforceManagedRouting(config, Platform.Windows)
        val once = config.toString()
        enforceManagedRouting(config, Platform.Windows)
        assertEquals(once, config.toString())
        val paths = listOf("C:/Games/VALORANT.EXE", "D:/steamapps/common/Riot Client/RiotClientServices.exe")
        for (path in paths) {
            val processRules = rules(config, "dns").filter { matchesApp(it, path) }
            assertEquals("existing-fake", processRules.first()["server"])
            assertEquals(listOf("A", "AAAA"), processRules.first()["query_type"])
            assertEquals("remote-dns", processRules[1]["server"])
            assertEquals("selected-server", rules(config, "route").first { matchesApp(it, path) }["outbound"])
        }
        val shared = rules(config, "dns").filter { it["domain_suffix"] == riotTunnelSuffixes }
        assertEquals(listOf("existing-fake", "remote-dns"), shared.map { it["server"] })
    }

    @Test
    fun `gaming guards are idempotent and desktop processes are not emitted on Android`() {
        for (platform in listOf(Platform.Windows, Platform.MacOs, Platform.Linux, Platform.Android)) {
            val config = options(platform)
            val once = config.toMap()
            enforceManagedRouting(config, platform)
            assertEquals(once, config)
            if (platform == Platform.Android) assertFalse(rules(config, "route").any { "process_name" in it || "process_path_regex" in it })
        }
    }
}
