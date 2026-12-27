package fr.husi.shiftvps

import fr.husi.ProtocolProvider
import fr.husi.database.DataStore
import fr.husi.database.ProxyEntity
import fr.husi.database.ProxyGroup
import fr.husi.database.SagerDatabase
import fr.husi.database.SubscriptionBean
import fr.husi.fmt.AbstractBean
import fr.husi.fmt.anytls.AnyTLSBean
import fr.husi.fmt.config.ConfigBean
import fr.husi.fmt.direct.DirectBean
import fr.husi.fmt.http.HttpBean
import fr.husi.fmt.hysteria.HysteriaBean
import fr.husi.fmt.internal.ChainBean
import fr.husi.fmt.internal.ProxySetBean
import fr.husi.fmt.juicity.JuicityBean
import fr.husi.fmt.masque.MASQUEBean
import fr.husi.fmt.mieru.MieruBean
import fr.husi.fmt.naive.NaiveBean
import fr.husi.fmt.openconnect.OpenConnectBean
import fr.husi.fmt.openvpn.OpenVPNBean
import fr.husi.fmt.shadowquic.ShadowQUICBean
import fr.husi.fmt.shadowsocks.ShadowsocksBean
import fr.husi.fmt.shadowtls.ShadowTLSBean
import fr.husi.fmt.snell.SnellBean
import fr.husi.fmt.socks.SOCKSBean
import fr.husi.fmt.ssh.SSHBean
import fr.husi.fmt.tailscale.TailcatBean
import fr.husi.fmt.tailscale.TailscaleBean
import fr.husi.fmt.trojan.TrojanBean
import fr.husi.fmt.trusttunnel.TrustTunnelBean
import fr.husi.fmt.tuic.TuicBean
import fr.husi.fmt.v2ray.VLESSBean
import fr.husi.fmt.v2ray.VMessBean
import fr.husi.fmt.wireguard.WireGuardBean
import fr.husi.group.RawUpdater
import fr.husi.ktx.applyDefaultValues
import fr.husi.test.HusiKoinTest
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

class ShiftVpsCompatibilityTest : HusiKoinTest() {
    override suspend fun postStartKoin() {
        DataStore.configurationStore.reset()
        DataStore.providerNaive.set(ProtocolProvider.CORE)
    }

    @Test
    fun `gaming is separate and only offered for unambiguous direct UDP profiles`() = runBlocking {
        fun node(host: String, udp: Boolean) = NaiveBean().apply {
            serverAddress = host
            serverPort = 443
            name = host
            udpOverTcp = udp
        }
        val direct = node("one.example", true)
        val relay = node("two.example", true)
        val noUdp = node("three.example", false)
        val source = listOf(direct, relay, noUdp)
        val ids = source.map { diagnosticServerId(ProxyEntity().putBean(it)) }
        val group = ShiftVpsServerGroup("de", "Германия", ids, "DE", listOf(ids[0], ids[2]))
        val feed = prepareManagedFeed(source, listOf(group))
        assertEquals(4, feed.size)
        val game = feed.last() as NaiveBean
        assertTrue(game.isGamingProfile())
        assertEquals(direct.serverAddress, game.serverAddress)
        assertFalse(direct.isGamingProfile())
        val candidates = feed.mapIndexed { i, bean ->
            ServerCandidate(i + 1L, diagnosticServerId(ProxyEntity().putBean(bean)), bean.displayName(),
                latencyMs = if (bean.isGamingProfile()) 10 else 80, gaming = bean.isGamingProfile())
        }
        val clusters = serverClusters(candidates, listOf(group))
        val normal = clusters.single { !it.gaming }
        val gaming = clusters.single { it.gaming }
        assertEquals(listOf(1L, 2L, 3L), normal.profileIds)
        assertEquals(listOf(4L), gaming.profileIds)
        assertEquals(gaming.profileIds, gaming.directProfileIds)
        assertTrue(normal.id != gaming.id)
        assertEquals("Игровой · Германия", gaming.name)
        assertFalse(rankServers(clusters.map { clusterRow(it, candidates) }).first().gaming)
        assertEquals(null, chooseRecoveryProfile(gaming, candidates, 4L) { candidate ->
            assertEquals(4L, candidate.profileId)
            ServerProbeResult.Inconclusive(ServerProbeFailure.Timeout)
        })
        assertTrue(serverClusters(candidates, emptyList()).none { it.gaming })
        assertEquals(3, prepareManagedFeed(source, listOf(group, group.copy(id = "another"))).size)
        assertEquals(3, prepareManagedFeed(source, emptyList()).size)
        direct.udpOverTcp = false
        assertEquals(3, prepareManagedFeed(source, listOf(group)).size)
        relay.name = "Игровой · подмена"
        assertTrue(prepareManagedFeed(source, listOf(group)).none { it.isGamingProfile() })
    }

    @Test
    fun `managed feed persists distinct gaming and ordinary profiles across refresh and withdrawal`() = runBlocking {
        val group = ProxyGroup(name = SHIFT_VPS_MANAGED_GROUP).applyDefaultValues()
        group.id = SagerDatabase.groupDao.createGroup(group)
        val original = "naive+https://fixture:fixture@game.example:443#Location"
        val json = """{"outbounds":[{"type":"naive","tag":"Location","server":"game.example","server_port":443,
            "username":"fixture","password":"fixture","tls":{"enabled":true,"server_name":"game.example"},
            "udp_over_tcp":true}]}"""
        val bean = assertNotNull(RawUpdater.parseRaw(original)).single()
        val ids = listOf(diagnosticServerId(ProxyEntity().putBean(bean)))
        val groups = listOf(ShiftVpsServerGroup("de", "Германия", ids, "DE", ids))
        suspend fun refresh(raw: String): Map<Boolean, Long> {
            val profiles = prepareManagedFeed(assertNotNull(RawUpdater.parseRaw(raw)), groups)
            RawUpdater.tidyProxies(profiles, SubscriptionBean(), group, false, mutableListOf())
            val stored = SagerDatabase.proxyDao.getByGroup(group.id).first()
            assertEquals(profiles.size, stored.size)
            return stored.associate { it.requireBean().isGamingProfile() to it.id }
        }
        val normal = refresh(original)
        val both = refresh(json)
        assertEquals(normal.getValue(false), both.getValue(false))
        assertTrue(both.getValue(false) != both.getValue(true))
        assertEquals(both, refresh(json))
        assertEquals(normal, refresh(original))
    }

    @Test
    fun `built-in Naive remains compatible with HTTPS QUIC and ECH`() = runBlocking {
        assertTrue(compatible(NaiveBean()))
        assertTrue(compatible(NaiveBean().apply { proto = NaiveBean.PROTO_QUIC }))
        assertTrue(compatible(NaiveBean().apply { enableEch = true }))
    }

    @Test
    fun `every other protocol and configuration bean is rejected by managed accounts`() = runBlocking {
        val unsupported = listOf(
            SOCKSBean(), HttpBean(), ShadowsocksBean(), VMessBean(), VLESSBean(), TrojanBean(),
            MieruBean(), HysteriaBean(), TuicBean(), JuicityBean(), SSHBean(), WireGuardBean(),
            OpenConnectBean(), OpenVPNBean(), MASQUEBean(), TailscaleBean(), TailcatBean(),
            ShadowTLSBean(), DirectBean(), AnyTLSBean(), ShadowQUICBean(), TrustTunnelBean(),
            SnellBean(), ProxySetBean(), ChainBean(), ConfigBean(),
        )
        for (bean in unsupported) {
            assertFalse(compatible(bean), bean::class.simpleName)
        }
    }

    @Test
    fun `plugin-only Naive options are rejected even when ECH is enabled`() = runBlocking {
        for (ech in listOf(false, true)) {
            assertFalse(compatible(NaiveBean().apply { enableEch = ech; noPostQuantum = true }))
            assertFalse(compatible(NaiveBean().apply { enableEch = ech; tunnelTimeout = 30 }))
            assertFalse(compatible(NaiveBean().apply { enableEch = ech; idleTimeout = 30 }))
        }
        DataStore.providerNaive.set(ProtocolProvider.PLUGIN)
        assertFalse(compatible(NaiveBean()))
    }

    @Test
    fun `mixed raw feed retains only Naive profiles in their original order`() = runBlocking {
        val parsed = assertNotNull(RawUpdater.parseRaw("""
            vless://00000000-0000-4000-8000-000000000000@ordinary.invalid:443?security=tls&type=xhttp&path=%2Ftest
            naive+https://test-user:test-password@first.invalid:443#First
            trojan://test-password@ordinary.invalid:443?security=tls&type=ws
            naive+https://test-user:test-password@second.invalid:443#Second
        """.trimIndent()))

        val compatible = prepareManagedFeed(parsed)

        assertEquals(listOf("first.invalid", "second.invalid"), compatible.map { it.serverAddress })
        assertTrue(compatible.all { it is NaiveBean })
        assertSame(parsed[1], compatible[0])
        assertSame(parsed[3], compatible[1])
    }

    @Test
    fun `feed without compatible Naive reports unsupported transport`() = runBlocking {
        val ordinaryOnly = assertFailsWith<ClientApiException> {
            prepareManagedFeed(listOf(VLESSBean(), TrojanBean(), TrustTunnelBean()))
        }
        assertEquals("unsupported_transport", ordinaryOnly.code)
        val pluginOnly = assertFailsWith<ClientApiException> {
            prepareManagedFeed(listOf(NaiveBean().apply { noPostQuantum = true }))
        }
        assertEquals("unsupported_transport", pluginOnly.code)
    }

    @Test
    fun `cached Naive profiles cannot override outbound type or complete configuration`() = runBlocking {
        assertFalse(compatible(NaiveBean().apply {
            customOutboundJson = """{"type":"trojan","server":"ordinary.invalid"}"""
        }))
        assertFalse(compatible(NaiveBean().apply {
            customConfigJson = """{"outbounds":[{"type":"direct","tag":"proxy"}]}"""
        }))
        assertTrue(compatible(NaiveBean()))
    }

    @Test
    fun `accepted Naive feeds cannot inject custom configurations or use protected server`() = runBlocking {
        val naive = NaiveBean().apply {
            customConfigJson = "untrusted-config"
            customOutboundJson = "untrusted-outbound"
        }
        val accepted = prepareManagedFeed(listOf(naive))
        assertSame(naive, accepted.single())
        assertEquals("", naive.customConfigJson)
        assertFailsWith<IllegalArgumentException> {
            prepareManagedFeed(listOf(NaiveBean().apply { serverAddress = "46.182.25.146" }))
        }
        assertEquals("", naive.customOutboundJson)
    }

    private suspend fun compatible(bean: AbstractBean): Boolean = isManagedProfileCompatible(ProxyEntity().putBean(bean))
}
