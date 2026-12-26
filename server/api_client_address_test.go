package server

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	grpcgw "github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// socket.ignore_forwarded_for: with it on, the client IP is the connection source on every path (HTTP, WebSocket
// upgrade, gRPC and gRPC through the embedded gateway); a client-set X-Forwarded-For is never used. With it off,
// behaviour is unchanged (the header is trusted).

func clientAddressTestConfig(ignore bool) Config {
	c := NewConfig(zap.NewNop())
	c.GetSocket().IgnoreForwardedFor = ignore
	return c
}

func httpRequestFrom(remote string, xff ...string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/v2/rpc/x", nil)
	r.RemoteAddr = remote
	for _, v := range xff {
		r.Header.Add("X-Forwarded-For", v)
	}
	return r
}

func TestExtractClientAddressFromRequest(t *testing.T) {
	cases := []struct {
		name   string
		ignore bool
		remote string
		xff    []string
		wantIP string
	}{
		{"off, no header: connection source", false, "203.0.113.7:51000", nil, "203.0.113.7"},
		{"off, client sets header: header wins (current behaviour, spoofable)", false, "203.0.113.7:51000", []string{"1.2.3.4"}, "1.2.3.4"},
		{"on, no header: connection source", true, "203.0.113.7:51000", nil, "203.0.113.7"},
		{"on, client sets header: ignored", true, "203.0.113.7:51000", []string{"1.2.3.4"}, "203.0.113.7"},
		{"on, client sets several headers / entries: ignored", true, "203.0.113.7:51000", []string{"1.2.3.4, 5.6.7.8", "9.9.9.9"}, "203.0.113.7"},
		{"on, IPv6 connection source", true, "[2001:db8::7]:51000", []string{"1.2.3.4"}, "2001:db8::7"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ip, _ := extractClientAddressFromRequest(zap.NewNop(), clientAddressTestConfig(tc.ignore), httpRequestFrom(tc.remote, tc.xff...))
			if ip != tc.wantIP {
				t.Fatalf("got %q, want %q", ip, tc.wantIP)
			}
		})
	}
}

func grpcContext(peerAddr string, md metadata.MD) context.Context {
	addr, err := net.ResolveTCPAddr("tcp", peerAddr)
	if err != nil {
		panic(err)
	}
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: addr})
	if md != nil {
		ctx = metadata.NewIncomingContext(ctx, md)
	}
	return ctx
}

// gatewayContext builds the incoming context the gRPC handler sees for an HTTP request that went through the embedded
// grpc-gateway: metadata produced by the vendored gateway itself (AnnotateContext), arriving from the loopback peer the
// gateway dials (api.go: 127.0.0.1:<port-1>).
func gatewayContext(t *testing.T, r *http.Request) context.Context {
	return gatewayContextFrom(t, r, "127.0.0.1:41234")
}

// gatewayMetadata is what the vendored gateway sends to the gRPC server for this HTTP request.
func gatewayMetadata(t *testing.T, r *http.Request) metadata.MD {
	t.Helper()
	ctx, err := grpcgw.AnnotateContext(context.Background(), grpcgw.NewServeMux(), r, "/nakama.api.Nakama/AuthenticateDevice")
	if err != nil {
		t.Fatal(err)
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	return md
}

func gatewayContextFrom(t *testing.T, r *http.Request, gatewayPeer string) context.Context {
	t.Helper()
	return grpcContext(gatewayPeer, gatewayMetadata(t, r))
}

func TestExtractClientAddressFromContext(t *testing.T) {
	spoofedGateway := httpRequestFrom("203.0.113.7:51000", "1.2.3.4")
	// A client can also try to inject metadata directly with a Grpc-Metadata- header.
	injectedGateway := httpRequestFrom("203.0.113.7:51000", "1.2.3.4")
	injectedGateway.Header.Set("Grpc-Metadata-X-Forwarded-For", "9.9.9.9")
	behindL7 := httpRequestFrom("198.51.100.20:40000", "203.0.113.7") // L7 proxy appended the real client

	cases := []struct {
		name   string
		ignore bool
		ctx    func(t *testing.T) context.Context
		wantIP string
	}{
		{"gRPC direct, off, no metadata: peer", false, func(*testing.T) context.Context { return grpcContext("203.0.113.7:51000", nil) }, "203.0.113.7"},
		{"gRPC direct, off, client metadata: metadata wins (current behaviour)", false, func(*testing.T) context.Context {
			return grpcContext("203.0.113.7:51000", metadata.Pairs("x-forwarded-for", "1.2.3.4"))
		}, "1.2.3.4"},
		{"gRPC direct, on, client metadata: peer", true, func(*testing.T) context.Context {
			return grpcContext("203.0.113.7:51000", metadata.Pairs("x-forwarded-for", "1.2.3.4"))
		}, "203.0.113.7"},
		{"gateway, off, no header: real RemoteAddr", false, func(t *testing.T) context.Context {
			return gatewayContext(t, httpRequestFrom("203.0.113.7:51000"))
		}, "203.0.113.7"},
		{"gateway, off, client header: header wins (current behaviour, spoofable)", false, func(t *testing.T) context.Context {
			return gatewayContext(t, spoofedGateway)
		}, "1.2.3.4"},
		{"gateway, on, no header: real RemoteAddr, not 127.0.0.1", true, func(t *testing.T) context.Context {
			return gatewayContext(t, httpRequestFrom("203.0.113.7:51000"))
		}, "203.0.113.7"},
		{"gateway, on, client header: ignored", true, func(t *testing.T) context.Context {
			return gatewayContext(t, spoofedGateway)
		}, "203.0.113.7"},
		{"gateway, on, client header and Grpc-Metadata injection: ignored", true, func(t *testing.T) context.Context {
			return gatewayContext(t, injectedGateway)
		}, "203.0.113.7"},
		{"gateway, on, behind an L7 proxy: the proxy (why this must stay off behind L7)", true, func(t *testing.T) context.Context {
			return gatewayContext(t, behindL7)
		}, "198.51.100.20"},
		{"gateway, on, IPv6 RemoteAddr", true, func(t *testing.T) context.Context {
			return gatewayContext(t, httpRequestFrom("[2001:db8::7]:51000", "1.2.3.4"))
		}, "2001:db8::7"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ip, _ := extractClientAddressFromContext(zap.NewNop(), clientAddressTestConfig(tc.ignore), tc.ctx(t))
			if ip != tc.wantIP {
				t.Fatalf("got %q, want %q", ip, tc.wantIP)
			}
		})
	}
}

func TestIgnoreForwardedForDefaultOff(t *testing.T) {
	if NewConfig(zap.NewNop()).GetSocket().IgnoreForwardedFor {
		t.Fatal("socket.ignore_forwarded_for must default to false")
	}
}

// With socket.address set to an IP the gateway dials that address, so its calls arrive from it instead of loopback.
func TestExtractClientAddressFromContextSocketAddress(t *testing.T) {
	withAddress := func(address string) Config {
		c := clientAddressTestConfig(true)
		c.GetSocket().Address = address
		return c
	}
	spoofed := func() *http.Request { return httpRequestFrom("203.0.113.7:51000", "1.2.3.4") }
	cases := []struct {
		name   string
		config Config
		ctx    func(t *testing.T) context.Context
		wantIP string
	}{
		{"address 10.0.0.5, gateway call from 10.0.0.5: real RemoteAddr, not the node IP", withAddress("10.0.0.5"), func(t *testing.T) context.Context {
			return gatewayContextFrom(t, spoofed(), "10.0.0.5:41234")
		}, "203.0.113.7"},
		{"address 10.0.0.5, gRPC direct from another host with metadata: peer", withAddress("10.0.0.5"), func(*testing.T) context.Context {
			return grpcContext("10.0.0.9:51000", metadata.Pairs("x-forwarded-for", "1.2.3.4"))
		}, "10.0.0.9"},
		{"address 0.0.0.0 (gateway dials loopback): other peers are not the gateway", withAddress("0.0.0.0"), func(*testing.T) context.Context {
			return grpcContext("10.0.0.5:51000", metadata.Pairs("x-forwarded-for", "1.2.3.4"))
		}, "10.0.0.5"},
		{"address 2001:db8::5, gateway call from it", withAddress("2001:db8::5"), func(t *testing.T) context.Context {
			return gatewayContextFrom(t, spoofed(), "[2001:db8::5]:41234")
		}, "203.0.113.7"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ip, _ := extractClientAddressFromContext(zap.NewNop(), tc.config, tc.ctx(t))
			if ip != tc.wantIP {
				t.Fatalf("got %q, want %q", ip, tc.wantIP)
			}
		})
	}
}

func TestIgnoreForwardedForWarnsOnHostNameAddress(t *testing.T) {
	for _, tc := range []struct {
		address string
		warn    bool
	}{{"", false}, {"10.0.0.5", false}, {"game-node-1.internal", true}} {
		core, logs := observer.New(zap.WarnLevel)
		c := clientAddressTestConfig(true)
		c.GetSocket().Address = tc.address
		warnings := ValidateConfig(zap.New(core), c)
		_, inMap := warnings["socket.address"]
		logged := logs.FilterField(zap.String("socket.address", tc.address)).Len() > 0
		if inMap != tc.warn || logged != tc.warn {
			t.Fatalf("address %q: warning in map %v, logged %v, want %v", tc.address, inMap, logged, tc.warn)
		}
	}
}

type clientAddressHealthServer struct {
	healthpb.UnimplementedHealthServer
}

func (clientAddressHealthServer) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

// Over a real gRPC connection (HTTP/2 framing, grpc-go metadata handling) the gateway's own x-forwarded-for value still
// arrives last, after the client's header and a Grpc-Metadata- injection. Guards against a grpc-go upgrade reordering
// multi-valued metadata.
func TestExtractClientAddressOverRealGrpcTransport(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfgOn, cfgOff := clientAddressTestConfig(true), clientAddressTestConfig(false)
	type result struct{ on, off string }
	results := make(chan result, 1)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		on, _ := extractClientAddressFromContext(zap.NewNop(), cfgOn, ctx)
		off, _ := extractClientAddressFromContext(zap.NewNop(), cfgOff, ctx)
		results <- result{on, off}
		return handler(ctx, req)
	}))
	healthpb.RegisterHealthServer(server, clientAddressHealthServer{})
	go func() { _ = server.Serve(lis) }()
	defer server.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	r := httpRequestFrom("203.0.113.7:51000", "1.2.3.4", "8.8.8.8, 7.7.7.7")
	r.Header.Set("Grpc-Metadata-X-Forwarded-For", "9.9.9.9")
	md := gatewayMetadata(t, r)
	for i := 0; i < 20; i++ {
		ctx := metadata.NewOutgoingContext(context.Background(), md)
		if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
		got := <-results
		if got.on != "203.0.113.7" {
			t.Fatalf("on: got %q, want the real RemoteAddr 203.0.113.7", got.on)
		}
		if got.off != "9.9.9.9" {
			// Documents the current behaviour with the switch off: the first value (here an injected one) is trusted.
			t.Fatalf("off: got %q, want 9.9.9.9 (unchanged behaviour)", got.off)
		}
	}
}
