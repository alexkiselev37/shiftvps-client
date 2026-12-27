# Gaming routes

The client creates an optional **Игровой · <location>** row when a managed Naive
profile has `udp_over_tcp` enabled and exactly one valid manifest group lists
its endpoint in `direct_endpoint_ids`. Keep the regular profile in the feed.
The client creates the extra choice locally. Do not duplicate the endpoint in
the feed or put the gaming label on a server.

## Before enabling a location

1. Verify the gateway with a temporary account on an isolated listener. Check
   ordinary HTTPS, connected UDP and UDP associations including replies from
   multiple destinations. Verify that private destinations remain denied.
2. From the intended customer networks, use the bundled core with QUIC enabled.
   Verify that an HTTP/3 request succeeds through the chosen Naive outbound.
   A TCP-only result cannot qualify the route. The app uses the two existing
   health-check hosts and retries only on path errors.
3. Use a separate test device. Check Steam sign-in, Epic downloads, joining a
   CS2 or Dota 2 match and voice chat. Compare median and p95 in-game latency,
   packet loss and disconnects against the same region on the same connection
   with the regular profile. Repeat with a download running. The app's HTTP/3
   measurement includes the path to the health-check host, so record match
   measurements separately.
4. Verify switching both ways, restarting the client and the Android tile.
   Check direct SSH, Russian services, notifications and mandatory Android app
   exclusions. The regular profile should keep its usual gaming exceptions.

## Withdrawal

Remove the UDP capability in the source catalog if the gateway stops supporting
it, then verify the published feed after the monitor projects the change.
Refresh the client and confirm the extra row disappears. An active gaming route
may recover only to another qualified direct endpoint in the same group. If
none remains, the client stops and prompts the user to select a server.
Removing the UDP capability also affects other uses of UDP on this endpoint.
