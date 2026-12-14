// Command snookerlan is the server for two-phone snooker matches.
//
//	go run .                          LAN mode: bind the computer's private Wi-Fi/LAN IPv4, port 8080
//	go run . -addr 192.168.1.42:8080  LAN mode with an explicit address
//	./snooker-server -public          internet mode for a host such as Render: all interfaces,
//	                                  port $PORT, access key from $SNOOKER_KEY required
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultPort       = 8080
	defaultPublicPort = 10000 // Render's default when $PORT is unset
	minKeyLength      = 16
)

func main() {
	addrFlag := flag.String("addr", "", "LAN mode listen address `ip:port`; default is the single private LAN IPv4 on port 8080")
	public := flag.Bool("public", false, "internet mode: listen on all interfaces at $PORT and require the access key in $SNOOKER_KEY")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	key := os.Getenv("SNOOKER_KEY")
	if err := checkKey(key, *public); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	var listenAddr string
	if *public {
		if *addrFlag != "" {
			fmt.Fprintln(os.Stderr, "-public takes its port from $PORT; do not combine it with -addr")
			os.Exit(2)
		}
		port, err := publicPort(os.Getenv("PORT"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		listenAddr = ":" + strconv.Itoa(port)
	} else {
		addr, err := chooseAddr(*addrFlag, lanCandidates())
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		listenAddr = addr.String()
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "listen:", err)
		os.Exit(1)
	}
	bound := ln.Addr().String()

	s := NewServer(Options{Logger: logger, AccessKey: key})
	hs := s.Serve(ln)
	fmt.Printf("Snooker server, protocol version %d\n", protocolVersion)
	if *public {
		host := os.Getenv("RENDER_EXTERNAL_HOSTNAME")
		if host == "" {
			host = "<your-host>"
		}
		fmt.Printf("  Internet mode, listening on %s (TLS is terminated by the host)\n", bound)
		fmt.Printf("  Health:    https://%s/health\n", host)
		fmt.Printf("  WebSocket: wss://%s/ws  (header Authorization: Bearer <SNOOKER_KEY>)\n", host)
	} else {
		fmt.Printf("  Health:    http://%s/health\n", bound)
		fmt.Printf("  WebSocket: ws://%s/ws\n", bound)
		if key != "" {
			fmt.Println("  Access key required (header Authorization: Bearer <SNOOKER_KEY>).")
		}
		fmt.Println("Both phones must be on this network and use this address. Ctrl-C stops the server.")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := hs.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("shutdown", "err", err)
	}
	s.Close()
}

// checkKey requires a strong enough key in internet mode. In LAN mode the
// key is optional.
func checkKey(key string, public bool) error {
	if key == "" {
		if public {
			return errors.New("-public needs an access key: set SNOOKER_KEY to a random string of at least 16 characters")
		}
		return nil
	}
	if len(key) < minKeyLength {
		return fmt.Errorf("SNOOKER_KEY must be at least %d characters", minKeyLength)
	}
	for _, r := range key {
		if r <= ' ' || r > '~' {
			return errors.New("SNOOKER_KEY may contain only printable ASCII characters without spaces")
		}
	}
	return nil
}

func publicPort(env string) (int, error) {
	if env == "" {
		return defaultPublicPort, nil
	}
	p, err := strconv.Atoi(env)
	if err != nil || p < 1 || p > 65535 {
		return 0, fmt.Errorf("PORT must be a port number, got %q", env)
	}
	return p, nil
}

// lanIface is a private IPv4 address on a physical-looking interface.
type lanIface struct {
	Name string
	Addr netip.Addr
}

// Virtual or peer-to-peer interfaces that phones on the Wi-Fi cannot reach.
var skipPrefixes = []string{"utun", "awdl", "llw", "bridge", "vmnet", "vboxnet", "docker", "veth", "anpi", "ap", "gif", "stf", "ipsec", "ppp", "tun", "tap"}

func lanCandidates() []lanIface {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []lanIface
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagRunning == 0 ||
			ifc.Flags&net.FlagLoopback != 0 || ifc.Flags&net.FlagPointToPoint != 0 {
			continue
		}
		if hasSkippedPrefix(ifc.Name) {
			continue
		}
		addrs, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			pfx, err := netip.ParsePrefix(a.String())
			if err != nil {
				continue
			}
			if ip := pfx.Addr(); ip.Is4() && ip.IsPrivate() {
				out = append(out, lanIface{Name: ifc.Name, Addr: ip})
			}
		}
	}
	return out
}

func hasSkippedPrefix(name string) bool {
	for _, p := range skipPrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// chooseAddr picks the listen address. An explicit -addr must be a private
// LAN or loopback IPv4 with a port; it never binds every interface.
func chooseAddr(flagValue string, cands []lanIface) (netip.AddrPort, error) {
	if flagValue != "" {
		ap, err := netip.ParseAddrPort(flagValue)
		if err != nil {
			return netip.AddrPort{}, fmt.Errorf("-addr must be ip:port, for example 192.168.1.42:8080 (%v)", err)
		}
		ip := ap.Addr()
		switch {
		case !ip.Is4():
			return netip.AddrPort{}, errors.New("-addr must be an IPv4 address")
		case ip.IsUnspecified():
			return netip.AddrPort{}, errors.New("-addr must name one interface, not 0.0.0.0")
		case !ip.IsPrivate() && !ip.IsLoopback():
			return netip.AddrPort{}, errors.New("-addr must be a private LAN address (10.x, 172.16-31.x, 192.168.x) or loopback; this service must not face the internet")
		}
		return ap, nil
	}
	switch len(cands) {
	case 0:
		return netip.AddrPort{}, errors.New("no private LAN IPv4 address found. Join the Wi-Fi network, or pass -addr ip:port")
	case 1:
		return netip.AddrPortFrom(cands[0].Addr, defaultPort), nil
	}
	var b strings.Builder
	b.WriteString("Several private LAN addresses were found. Choose the one on the phones' Wi-Fi network:\n")
	for _, c := range cands {
		fmt.Fprintf(&b, "  %-8s go run . -addr %s:%d   (ws://%s:%d/ws)\n", c.Name, c.Addr, defaultPort, c.Addr, defaultPort)
	}
	return netip.AddrPort{}, errors.New(strings.TrimRight(b.String(), "\n"))
}
