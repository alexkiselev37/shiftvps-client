//go:build with_quic

package urltest_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/quic-go/http3"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/uot"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xchacha20-poly1305/husi/libcore/v2/urltest"
)

type testCertificateStore struct {
	pool *x509.CertPool
}

func (s *testCertificateStore) Name() string                                   { return "test" }
func (s *testCertificateStore) Start(adapter.StartStage, *adapter.Scope) error { return nil }
func (s *testCertificateStore) Pool() *x509.CertPool                           { return s.pool }
func (s *testCertificateStore) ExclusiveAnchors() bool                         { return true }

// Exercise the UDP-over-TCP framing used by Naive, with a loopback UDP
// socket on the server side. Never fall back to a normal TCP request.
type testUoTGateway struct {
	N.Dialer
}

type testGamingOutbound struct{ *uot.Client }

func (testGamingOutbound) Type() string           { return "naive" }
func (testGamingOutbound) Tag() string            { return "game" }
func (testGamingOutbound) Network() []string      { return []string{N.NetworkTCP, N.NetworkUDP} }
func (testGamingOutbound) Dependencies() []string { return nil }
func (testGamingOutbound) MultiplexEnabled() bool { return true }

var _ adapter.OutboundWithMultiplex = testGamingOutbound{}

func (g testUoTGateway) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if network != N.NetworkTCP || destination != uot.RequestDestination(uot.Version) {
		return nil, net.UnknownNetworkError(network)
	}
	conn, err := (&net.ListenConfig{}).ListenPacket(ctx, "udp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return uot.NewServerConn(conn, uot.Version), nil
}

// Unlike the HTTP/3 check, TUN traffic can use one association for several peers.
func TestGamingPacketAssociation(t *testing.T) {
	first, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })
	second, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.Close() })
	client := &uot.Client{Version: uot.Version, Dialer: testUoTGateway{}}
	conn, err := client.ListenPacket(t.Context(), M.SocksaddrFromNet(first.LocalAddr()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	deadline := time.Now().Add(5 * time.Second)
	require.NoError(t, conn.SetDeadline(deadline))
	for i, peer := range []net.PacketConn{first, second, first} {
		require.NoError(t, peer.SetDeadline(deadline))
		payload := bytes.Repeat([]byte{byte(i + 1)}, []int{64, 1200, 1350}[i])
		_, err = conn.WriteTo(payload, peer.LocalAddr())
		require.NoError(t, err)
		buf := make([]byte, 1500)
		n, from, err := peer.ReadFrom(buf)
		require.NoError(t, err)
		require.Equal(t, payload, buf[:n])
		_, err = peer.WriteTo(buf[:n], from)
		require.NoError(t, err)
		n, source, err := conn.ReadFrom(buf)
		require.NoError(t, err)
		require.Equal(t, peer.LocalAddr().String(), source.String())
		require.Equal(t, payload, buf[:n])
	}
}

func TestMeasureHTTP3(t *testing.T) {
	var requests atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	tlsServer := httptest.NewTLSServer(handler)
	t.Cleanup(tlsServer.Close)
	rootCAs := tlsServer.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs

	packetConn, err := net.ListenPacket(N.NetworkUDP, "127.0.0.1:0")
	require.NoError(t, err)
	tlsConfig := tlsServer.TLS.Clone()
	tlsConfig.NextProtos = []string{http3.NextProtoH3}
	server := &http3.Server{Handler: handler, TLSConfig: tlsConfig}
	go server.Serve(packetConn)
	t.Cleanup(func() {
		_ = server.Close()
		_ = packetConn.Close()
	})

	ctx := service.ContextWith[adapter.CertificateStore](t.Context(), &testCertificateStore{pool: rootCAs})
	address := packetConn.LocalAddr().String()
	for _, scheme := range []string{"http3", "quic"} {
		requests.Store(0)
		_, err = urltest.Measure(ctx, scheme+"://"+address+"/", N.SystemDialer, urltest.UnifiedDelay)
		require.NoError(t, err, scheme)
		assert.Equal(t, int32(2), requests.Load(), scheme)
	}
	t.Run("gaming-over-uot", func(t *testing.T) {
		requests.Store(0)
		dialer := testGamingOutbound{&uot.Client{Version: uot.Version, Dialer: testUoTGateway{}}}
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := urltest.Measure(bounded, "http3://"+address+"/generate_204", dialer, 0)
		require.NoError(t, err)
		assert.Equal(t, int32(1), requests.Load())
	})
}
