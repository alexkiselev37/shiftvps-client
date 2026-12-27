package fr.husi.shiftvps

import java.time.YearMonth
import java.time.ZonedDateTime
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class MobileTunnelUsageTest {
    private val now = ZonedDateTime.parse("2026-12-27T18:00:00+03:00")
    private val month = YearMonth.from(now)

    @Test
    fun onlyUnambiguousPhysicalCellularNetworksQualify() {
        assertEquals(TunnelTransport.Mobile, tunnelTransport(cellular = true, wifi = false, vpn = false))
        assertEquals(TunnelTransport.Wifi, tunnelTransport(cellular = false, wifi = true, vpn = false))
        assertEquals(TunnelTransport.Unknown, tunnelTransport(cellular = true, wifi = true, vpn = false))
        assertEquals(TunnelTransport.Unknown, tunnelTransport(cellular = false, wifi = false, vpn = false))
        assertEquals(TunnelTransport.Unknown, tunnelTransport(cellular = true, wifi = false, vpn = true))
    }

    @Test
    fun ambiguousWindowsAreSkippedAndStableMobileSamplesAreDrainedOnce() {
        val counter = MobileUsageCounter()
        counter.sample(100, 1000, 1000, now)
        counter.networkChanged(TunnelTransport.Wifi, 1000)
        counter.sample(200, 1000, 2000, now)
        counter.networkChanged(TunnelTransport.Mobile, 2500)
        counter.sample(300, 1000, 3000, now)
        assertNull(counter.takePending())
        counter.networkChanged(TunnelTransport.Mobile, 3100)
        counter.sample(40, 1000, 3500, now)
        counter.sample(50, 1000, 4500, now)
        counter.networkChanged(TunnelTransport.Unknown, 4600)
        counter.sample(600, 1000, 6000, now)
        counter.networkChanged(TunnelTransport.Mobile, 6200)
        counter.sample(700, 1000, 7000, now)
        assertEquals(MobileUsage(month, 90), counter.takePending())
        assertNull(counter.takePending())
    }

    @Test
    fun localCalendarRolloverExcludesMixedIntervalAndPreviousMonth() {
        val counter = MobileUsageCounter()
        counter.networkChanged(TunnelTransport.Mobile, 0)
        val midnight = ZonedDateTime.parse("2027-01-01T00:00:00.500+03:00")
        counter.sample(20, 1000, 1000, midnight.minusSeconds(1))
        counter.sample(40, 1000, 2000, midnight)
        counter.sample(60, 1000, 3000, midnight.plusSeconds(1))
        val january = MobileUsage(YearMonth.of(2027, 1), 60)
        assertEquals(january, counter.takePending())
        assertEquals(60L, january.plusStored("2026-12", 900))
        assertEquals(960L, january.plusStored("2027-01", 900))
    }

    @Test
    fun emptyInvalidAndOverflowingDeltasCannotProduceNegativeUsage() {
        val counter = MobileUsageCounter()
        counter.networkChanged(TunnelTransport.Mobile, 0)
        counter.sample(0, 1000, 1000, now)
        counter.sample(-20, 1000, 2000, now)
        assertNull(counter.takePending())
        counter.sample(Long.MAX_VALUE, 1000, 3000, now)
        counter.sample(10, 1000, 4000, now)
        assertEquals(MobileUsage(month, Long.MAX_VALUE), counter.takePending())
        assertEquals(Long.MAX_VALUE, MobileUsage(month, 2).plusStored(month.toString(), Long.MAX_VALUE))
    }
}
