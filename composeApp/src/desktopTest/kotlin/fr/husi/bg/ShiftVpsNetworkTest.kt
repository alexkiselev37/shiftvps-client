package fr.husi.bg

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

class ShiftVpsNetworkTest {
    @Test
    fun creatingTheTunIsNotAChangeOfUplink() {
        val uplink = setOf("wifi:192.168.10.2/24")
        assertEquals(uplink, physicalNetworkSnapshot(uplink + "tun:172.19.0.1/28"))
        assertEquals(uplink, physicalNetworkSnapshot(uplink + "utun4:fdfe:dcba:9876:0:0:0:0:1%utun4/126"))
        assertNotEquals(uplink, physicalNetworkSnapshot(uplink + "wifi2:172.19.0.1/16"))
    }
}
