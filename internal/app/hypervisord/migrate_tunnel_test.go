// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/internal/app/hypervisord"
	"github.com/siderolabs/talos/internal/pkg/libvirt/domain"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
)

// Stream kinds, as a peer of the tunnel names them after the token.
const (
	kindControl byte = 1
	kindMemory  byte = 2
	kindDisks   byte = 3
)

// testToken is a token of the right size, for the requests which never reach a tunnel.
var testToken = bytes.Repeat([]byte{0x42}, 32)

var (
	testCertificateOnce  sync.Once
	testCertificateBytes []byte
)

// testCertificate is a certificate of the kind a destination makes, for the requests which never
// reach a tunnel.
func testCertificate(t *testing.T) []byte {
	t.Helper()

	testCertificateOnce.Do(func() {
		testCertificateBytes = selfSigned(t)
	})

	return testCertificateBytes
}

func selfSigned(t *testing.T) []byte {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	return der
}

// shortTempDir makes a directory whose path leaves room for the sockets of a migration, which
// the test name of t.TempDir does not.
func shortTempDir(t *testing.T) string {
	t.Helper()

	dir, err := os.MkdirTemp("", "mig") //nolint:usetesting // t.TempDir() is named after the test, and a socket path is short
	require.NoError(t, err)

	t.Cleanup(func() { os.RemoveAll(dir) }) //nolint:errcheck

	return dir
}

// migrateTo is a request to migrate a virtual machine to a destination nothing listens on, which
// carries the identity of a tunnel.
func migrateTo(t *testing.T, name string) *machine.VirtualMachineMigrateRequest {
	t.Helper()

	return &machine.VirtualMachineMigrateRequest{
		Name: name, DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken,
	}
}

func dialPort(t *testing.T, port int) (net.Conn, error) {
	t.Helper()

	return (&net.Dialer{}).DialContext(t.Context(), "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
}

// fakeSocket plays the QEMU of a host, or its NBD server: it greets with its tag, then echoes.
func fakeSocket(t *testing.T, path, tag string) {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)

	var served sync.WaitGroup

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			served.Go(func() {
				defer conn.Close() //nolint:errcheck

				if _, writeErr := conn.Write([]byte(tag)); writeErr != nil {
					return
				}

				io.Copy(conn, conn) //nolint:errcheck

				conn.(*net.UnixConn).CloseWrite() //nolint:errcheck
			})
		}
	}()

	t.Cleanup(func() {
		listener.Close() //nolint:errcheck
		served.Wait()
	})
}

// exchange sends a message through a socket and expects the tag and the echo back.
func exchange(path, tag, message string) error {
	conn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", path)
	if err != nil {
		return err
	}

	defer conn.Close() //nolint:errcheck

	if err = conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}

	greeting := make([]byte, len(tag))
	if _, err = io.ReadFull(conn, greeting); err != nil {
		return fmt.Errorf("read the greeting: %w", err)
	}

	if string(greeting) != tag {
		return fmt.Errorf("greeted with %q, not %q", greeting, tag)
	}

	reply, err := roundTrip(conn, message)
	if err != nil {
		return err
	}

	if reply != message {
		return fmt.Errorf("echoed %q, not %q", reply, message)
	}

	return nil
}

// pinned is how a source host talks to a destination: TLS 1.3, and the certificate it was told.
func pinned(certificate []byte) *tls.Config {
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, //nolint:gosec // the certificate is compared below
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 || !bytes.Equal(state.PeerCertificates[0].Raw, certificate) {
				return errors.New("unexpected certificate")
			}

			return nil
		},
	}
}

func hello(token []byte, kind byte) []byte {
	return append(append([]byte{}, token...), kind)
}

// speak connects to a tunnel from a local address, writes what it is given, and returns what the
// tunnel answers, which is nothing for a peer it refuses. A nil config speaks plain TCP.
func speak(t *testing.T, local string, port int, config *tls.Config, message []byte) ([]byte, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	dialer := &net.Dialer{}
	if local != "" {
		dialer.LocalAddr = &net.TCPAddr{IP: net.ParseIP(local)}
	}

	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))

	var conn net.Conn

	var err error

	if config == nil {
		conn, err = dialer.DialContext(ctx, "tcp", address)
	} else {
		conn, err = (&tls.Dialer{NetDialer: dialer, Config: config}).DialContext(ctx, "tcp", address)
	}

	if err != nil {
		return nil, err
	}

	defer conn.Close() //nolint:errcheck

	if err = conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, err
	}

	if _, err = conn.Write(message); err != nil {
		return nil, err
	}

	reply := make([]byte, 64)
	n, err := conn.Read(reply)

	return reply[:n], err
}

// destinationHost is a host prepared to take the virtual machine vm1 over, with a daemon and a QEMU
// of its own, as far as the tunnel is concerned.
type destinationHost struct {
	client machine.HypervisorServiceClient
	daemon *fakeDaemon
	base   string
	tunnel incomingTunnel
}

func newDestination(t *testing.T, source string) *destinationHost {
	t.Helper()

	host := &destinationHost{daemon: newFakeDaemon(t), base: shortTempDir(t)}

	host.client = powerClient(t, setup(t), nil,
		hypervisord.WithMigrationConnector(nil, host.daemon.dial), hypervisord.WithMigrationDirectory(host.base))
	host.tunnel = openIncoming(t, host.client, source)

	return host
}

// withSockets starts the QEMU and the NBD server which listen in the directory of the migration.
func (h *destinationHost) withSockets(t *testing.T) *destinationHost {
	t.Helper()

	fakeSocket(t, filepath.Join(h.base, "vm1", "qemu.sock"), "qemu:")
	fakeSocket(t, filepath.Join(h.base, "vm1", "nbd.sock"), "nbd:")

	return h
}

func (h *destinationHost) dir() string { return filepath.Join(h.base, "vm1") }

func TestMigrateIncomingMakesAnIdentityForEachPreparation(t *testing.T) {
	t.Parallel()

	first := newDestination(t, "127.0.0.1")

	certificate, err := x509.ParseCertificate(first.tunnel.certificate)
	require.NoError(t, err)

	require.IsType(t, &ecdsa.PublicKey{}, certificate.PublicKey)
	require.Equal(t, elliptic.P256(), certificate.PublicKey.(*ecdsa.PublicKey).Curve)
	require.WithinDuration(t, time.Now(), certificate.NotBefore, 10*time.Minute)
	require.WithinDuration(t, time.Now().Add(15*time.Minute), certificate.NotAfter, 10*time.Minute)
	require.Len(t, first.tunnel.token, 32)

	second := newDestination(t, "127.0.0.1")

	require.NotEqual(t, first.tunnel.certificate, second.tunnel.certificate)
	require.NotEqual(t, first.tunnel.token, second.tunnel.token)

	// Preparing again replaces the identity and the window of the same virtual machine.
	again, err := first.client.MigrateIncoming(t.Context(), &machine.VirtualMachineMigrateIncomingRequest{Name: "vm1", SourceAddress: "127.0.0.1"})
	require.NoError(t, err)
	require.NotEqual(t, first.tunnel.token, again.GetToken())
	require.NotEqual(t, uint32(0), again.GetPort())

	_, err = dialPort(t, first.tunnel.port)
	require.Error(t, err, "the previous window is closed")
}

func TestMigrateIncomingRefusesANameWhichIsNotAPath(t *testing.T) {
	t.Parallel()

	st := setup(t)
	c := powerClient(t, st, nil, hypervisord.WithMigrationConnector(nil, newFakeDaemon(t).dial))

	for _, name := range []string{"../vm", "a/b", ".", "..", ".hidden", "vm_1", "vm 1", string(bytes.Repeat([]byte("a"), 200))} {
		_, err := c.MigrateIncoming(t.Context(), &machine.VirtualMachineMigrateIncomingRequest{Name: name, SourceAddress: "192.0.2.1"})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%q: %v", name, err)
		require.Empty(t, overridePower(t, st, name))
	}
}

// A tunnel between two service instances: each stream reaches its own socket, in both directions,
// and the source directory is gone once Migrate returns.
func TestMigrationTunnelCarriesEachStreamToItsSocket(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.1").withSockets(t)

	srcBase := shortTempDir(t)
	srcDir := filepath.Join(srcBase, "vm1")
	migrations := &migrationClient{}

	var (
		exchanged                   error
		dirMode, socketMode         fs.FileMode
		baseMode                    fs.FileMode
		streams                     = map[string]string{"driver.sock": "", "qemu.sock": "qemu:", "nbd.sock": "nbd:"}
		streamsMu                   sync.Mutex
		driverDials, concurrentDone = 0, make(chan error, 8)
	)

	migrations.during = func(options domain.MigrateOptions) error {
		streamsMu.Lock()
		defer streamsMu.Unlock()

		for _, mode := range []struct {
			path string
			into *fs.FileMode
		}{{srcDir, &dirMode}, {filepath.Join(srcDir, "qemu.sock"), &socketMode}, {srcBase, &baseMode}} {
			info, err := os.Stat(mode.path)
			if err != nil {
				return err
			}

			*mode.into = info.Mode()
		}

		for socket, tag := range streams {
			if err := exchange(filepath.Join(srcDir, socket), tag, "through "+socket); err != nil {
				exchanged = errors.Join(exchanged, fmt.Errorf("%s: %w", socket, err))
			}
		}

		// Several connections of a stream at once, as libvirt opens them.
		for i := range 4 {
			go func() {
				concurrentDone <- exchange(filepath.Join(srcDir, "driver.sock"), "", fmt.Sprintf("session %d", i))
			}()
		}

		for range 4 {
			if err := <-concurrentDone; err != nil {
				exchanged = errors.Join(exchanged, err)
			}

			driverDials++
		}

		// One connection of the disks stream for each disk to copy, at once.
		exchanged = errors.Join(exchanged, exchangeAtOnce(filepath.Join(srcDir, "nbd.sock"), "nbd:", "disk", 3))

		return nil
	}

	source := migrateClient(t, readyToMigrate(t), migrations, &migrationClient{}, hypervisord.WithMigrationDirectory(srcBase))

	err := migrate(t.Context(), source, &machine.VirtualMachineMigrateRequest{
		Name: "vm1", DestinationAddress: "127.0.0.1", DestinationPort: uint32(destination.tunnel.port),
		DestinationCertificate: destination.tunnel.certificate, Token: destination.tunnel.token,
	})
	require.NoError(t, err)

	streamsMu.Lock()
	defer streamsMu.Unlock()

	require.NoError(t, exchanged)
	require.Equal(t, 4, driverDials)
	require.Equal(t, 5, destination.daemon.dialCount(), "the control stream reaches the daemon, once per connection")

	// QEMU does not run as root: it reaches the directory and its sockets, and creates its own there.
	require.Equal(t, fs.ModeDir|fs.ModeSticky|0o777, dirMode)
	require.Equal(t, fs.ModeSocket|0o666, socketMode)
	require.Equal(t, fs.ModeDir|0o711, baseMode&^fs.ModeSticky)

	require.NoDirExists(t, srcDir, "the source directory goes with the migration")
	require.DirExists(t, destination.dir(), "the destination directory stays until its window ends")
}

func TestMigrationTunnelDirectoryAndSocketsGoWhenMigrateFails(t *testing.T) {
	t.Parallel()

	srcBase := shortTempDir(t)
	migrations := &migrationClient{err: errors.New("destination refused")}
	domains := &migrationClient{domains: []domain.Domain{{Name: "vm1"}}}

	var inside bool

	migrations.during = func(domain.MigrateOptions) error {
		inside = true

		if _, err := os.Stat(filepath.Join(srcBase, "vm1", "driver.sock")); err != nil {
			return err
		}

		return nil
	}

	c := migrateClient(t, readyToMigrate(t), migrations, domains, hypervisord.WithMigrationDirectory(srcBase))

	err := migrate(t.Context(), c, &machine.VirtualMachineMigrateRequest{
		Name: "vm1", DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken,
	})
	require.Equal(t, codes.Aborted, status.Code(err), err)
	require.True(t, inside)
	require.NoDirExists(t, filepath.Join(srcBase, "vm1"))
}

func TestMigrationTunnelDirectoryGoesWhenTheTunnelCannotOpen(t *testing.T) {
	t.Parallel()

	// A file where the base directory should be: nothing can be listened on.
	srcBase := filepath.Join(shortTempDir(t), "file")
	require.NoError(t, os.WriteFile(srcBase, nil, 0o600))

	st := readyToMigrate(t)
	migrations := &migrationClient{}
	c := migrateClient(t, st, migrations, &migrationClient{}, hypervisord.WithMigrationDirectory(srcBase))

	err := migrate(t.Context(), c, &machine.VirtualMachineMigrateRequest{
		Name: "vm1", DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken,
	})
	require.Equal(t, codes.Unavailable, status.Code(err), err)
	require.Zero(t, migrations.calls, "no migration starts without a tunnel")
	require.Empty(t, overridePower(t, st, "vm1"), "the override is put back")
}

func TestMigrateRefusesARequestWithoutTheIdentityOfTheDestination(t *testing.T) {
	t.Parallel()

	st := readyToMigrate(t)
	migrations := &migrationClient{}
	c := migrateClient(t, st, migrations, &migrationClient{})

	for name, request := range map[string]*machine.VirtualMachineMigrateRequest{
		"no certificate":    {Token: testToken},
		"garbage":           {DestinationCertificate: []byte("not a certificate"), Token: testToken},
		"no token":          {DestinationCertificate: testCertificate(t)},
		"short token":       {DestinationCertificate: testCertificate(t), Token: testToken[:16]},
		"nothing":           {},
		"token as the cert": {DestinationCertificate: testToken, Token: testCertificate(t)},
	} {
		request.Name, request.DestinationAddress, request.DestinationPort = "vm1", "192.0.2.2", 16509

		err := migrate(t.Context(), c, request)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
	}

	require.Zero(t, migrations.calls)
	require.Empty(t, overridePower(t, st, "vm1"), "a refused request changes nothing")

	err := migrate(t.Context(), c, &machine.VirtualMachineMigrateRequest{
		Name: "../vm1", DestinationAddress: "192.0.2.2", DestinationPort: 16509, DestinationCertificate: testCertificate(t), Token: testToken,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)
}

func TestMigrationTunnelRefusesAWrongToken(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.1").withSockets(t)

	wrong := append([]byte{}, destination.tunnel.token...)
	wrong[0] ^= 1

	for name, message := range map[string][]byte{
		"wrong token":      hello(wrong, kindControl),
		"empty token":      hello(make([]byte, 32), kindMemory),
		"truncated":        destination.tunnel.token[:10],
		"unknown stream":   hello(destination.tunnel.token, 9),
		"no stream":        hello(destination.tunnel.token, 0),
		"wrong token disk": hello(wrong, kindDisks),
	} {
		reply, err := speak(t, "", destination.tunnel.port, pinned(destination.tunnel.certificate), message)
		require.Empty(t, reply, name)
		require.Error(t, err, name)
	}

	require.Zero(t, destination.daemon.dialCount(), "the daemon is never reached")

	// The right token reaches the stream it names, on the same tunnel, afterwards.
	reply, err := speak(t, "", destination.tunnel.port, pinned(destination.tunnel.certificate), append(hello(destination.tunnel.token, kindMemory), "x"...))
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(string(reply), "qemu:"), "%q", reply)
}

func TestMigrationTunnelRoutesEachKindToItsSocket(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.1").withSockets(t)

	for kind, want := range map[byte]string{kindMemory: "qemu:", kindDisks: "nbd:"} {
		reply, err := speak(t, "", destination.tunnel.port, pinned(destination.tunnel.certificate), hello(destination.tunnel.token, kind))
		require.NoError(t, err)
		require.Equal(t, want, string(reply))
	}

	require.Zero(t, destination.daemon.dialCount())

	// The control stream is the daemon, which only echoes.
	reply, err := speak(t, "", destination.tunnel.port, pinned(destination.tunnel.certificate), append(hello(destination.tunnel.token, kindControl), "ping"...))
	require.NoError(t, err)
	require.Equal(t, "ping", string(reply))
	require.Equal(t, 1, destination.daemon.dialCount())
}

// A source which was given another certificate than the one the destination presents refuses it,
// and sends neither the token nor anything of the migration.
func TestMigrationTunnelSourceRefusesAnotherCertificate(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.1").withSockets(t)
	other := newDestination(t, "127.0.0.1")

	srcBase := shortTempDir(t)
	migrations := &migrationClient{}

	var refused error

	migrations.during = func(domain.MigrateOptions) error {
		refused = exchange(filepath.Join(srcBase, "vm1", "qemu.sock"), "qemu:", "secret guest memory")

		return nil
	}

	c := migrateClient(t, readyToMigrate(t), migrations, &migrationClient{}, hypervisord.WithMigrationDirectory(srcBase))

	err := migrate(t.Context(), c, &machine.VirtualMachineMigrateRequest{
		Name: "vm1", DestinationAddress: "127.0.0.1", DestinationPort: uint32(destination.tunnel.port),
		DestinationCertificate: other.tunnel.certificate, Token: destination.tunnel.token,
	})
	require.NoError(t, err)

	require.Error(t, refused, "nothing comes back through a tunnel which was not accepted")
	require.Zero(t, destination.daemon.dialCount())
}

func TestMigrationTunnelRefusesPeersWhichDoNotSpeakTLS13(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.1").withSockets(t)
	token := destination.tunnel.token

	// Plain TCP, with the token and what a client of the old relay sent; then something else entirely.
	for _, message := range [][]byte{append(hello(token, kindControl), "libvirt greeting"...), []byte("GET / HTTP/1.0\r\n\r\n")} {
		reply, err := speak(t, "", destination.tunnel.port, nil, message)
		requireRefusedInTLS(t, reply, err)
	}

	// TLS 1.2 and below.
	old := pinned(destination.tunnel.certificate)
	old.MinVersion, old.MaxVersion = tls.VersionTLS10, tls.VersionTLS12

	reply, err := speak(t, "", destination.tunnel.port, old, hello(token, kindControl))
	require.Empty(t, reply)
	require.Error(t, err)

	require.Zero(t, destination.daemon.dialCount())
}

// requireRefusedInTLS checks the answer of the tunnel to a peer which does not speak TLS: a TLS alert record, or
// the connection closed with nothing. Whether the close comes with the alert or after it depends on timing.
func requireRefusedInTLS(t *testing.T, reply []byte, err error) {
	t.Helper()

	if len(reply) == 0 {
		require.Error(t, err)

		return
	}

	require.Equal(t, byte(21), reply[0], "only a TLS alert comes back: %q", reply)
}

func TestMigrationTunnelRefusesAnotherSourceAddress(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.2").withSockets(t)
	config := pinned(destination.tunnel.certificate)
	message := append(hello(destination.tunnel.token, kindControl), "ping"...)

	// Right certificate, right token, wrong address.
	reply, err := speak(t, "127.0.0.1", destination.tunnel.port, config, message)
	require.Empty(t, reply)
	require.Error(t, err)
	require.Zero(t, destination.daemon.dialCount())

	reply, err = speak(t, "127.0.0.2", destination.tunnel.port, config, message)
	require.NoError(t, err)
	require.Equal(t, "ping", string(reply))
}

func TestMigrationTunnelAnIPv4MappedSourceIsTheIPv4Source(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "::ffff:127.0.0.2")

	reply, err := speak(t, "127.0.0.2", destination.tunnel.port, pinned(destination.tunnel.certificate),
		append(hello(destination.tunnel.token, kindControl), "mapped"...))
	require.NoError(t, err)
	require.Equal(t, "mapped", string(reply))
}

// Ending a migration on its destination cuts the connections of its tunnel, not only its port, and
// removes the directory.
func TestMigrateEndCutsTunnelConnectionsAndRemovesTheDirectory(t *testing.T) {
	t.Parallel()

	destination := newDestination(t, "127.0.0.1").withSockets(t)

	for _, kind := range []byte{kindControl, kindMemory} {
		conn, err := (&tls.Dialer{Config: pinned(destination.tunnel.certificate)}).DialContext(t.Context(), "tcp",
			net.JoinHostPort("127.0.0.1", strconv.Itoa(destination.tunnel.port)))
		require.NoError(t, err)

		t.Cleanup(func() { conn.Close() }) //nolint:errcheck

		_, err = conn.Write(hello(destination.tunnel.token, kind))
		require.NoError(t, err)

		if kind == kindMemory {
			greeting := make([]byte, len("qemu:"))
			_, err = io.ReadFull(conn, greeting)
			require.NoError(t, err)
		}

		reply, err := roundTrip(conn, "before")
		require.NoError(t, err)
		require.Equal(t, "before", reply)

		defer func() {
			_, err := roundTrip(conn, "after")
			require.Error(t, err, "the connection of the tunnel is cut")
		}()
	}

	require.DirExists(t, destination.dir())

	_, err := destination.client.MigrateEnd(t.Context(), &machine.VirtualMachineMigrateEndRequest{Name: "vm1"})
	require.NoError(t, err)

	require.NoDirExists(t, destination.dir())

	_, err = dialPort(t, destination.tunnel.port)
	require.Error(t, err)
}

// A migration which outlasts the window keeps its tunnel directory, and only the end of its last
// stream removes it.
func TestMigrationTunnelDirectoryStaysWhileAStreamIsRelayedPastTheWindow(t *testing.T) {
	t.Parallel()

	base := shortTempDir(t)
	daemon := newFakeDaemon(t)
	clock := clockwork.NewFakeClock()
	c := powerClient(t, setup(t), nil, hypervisord.WithMigrationConnector(nil, daemon.dial),
		hypervisord.WithMigrationDirectory(base), hypervisord.WithIncomingWindow(2*time.Second),
		hypervisord.WithMigrationClock(clock))
	tunnel := openIncoming(t, c, "127.0.0.1")

	conn, err := (&tls.Dialer{Config: pinned(tunnel.certificate)}).DialContext(t.Context(), "tcp",
		net.JoinHostPort("127.0.0.1", strconv.Itoa(tunnel.port)))
	require.NoError(t, err)

	t.Cleanup(func() { conn.Close() }) //nolint:errcheck

	_, err = conn.Write(hello(tunnel.token, kindControl))
	require.NoError(t, err)

	reply, err := roundTrip(conn, "before")
	require.NoError(t, err)
	require.Equal(t, "before", reply)

	clock.Advance(2 * time.Second)

	require.Eventually(t, func() bool {
		other, dialErr := dialPort(t, tunnel.port)
		if dialErr == nil {
			other.Close() //nolint:errcheck
		}

		return dialErr != nil
	}, 30*time.Second, 50*time.Millisecond, "the port closes with the window")

	require.DirExists(t, filepath.Join(base, "vm1"), "a stream is still relayed")

	reply, err = roundTrip(conn, "after")
	require.NoError(t, err, "the migration under way is not cut")
	require.Equal(t, "after", reply)

	require.NoError(t, conn.Close())

	require.Eventually(t, func() bool {
		_, statErr := os.Stat(filepath.Join(base, "vm1"))

		return os.IsNotExist(statErr)
	}, 30*time.Second, 50*time.Millisecond, "the last stream to end removes the directory")
}

// exchangeAtOnce opens several connections to a socket at once, and exchanges a message on each.
func exchangeAtOnce(path, tag, name string, count int) error {
	done := make(chan error, count)

	for i := range count {
		go func() { done <- exchange(path, tag, fmt.Sprintf("%s %d", name, i)) }()
	}

	var err error

	for range count {
		err = errors.Join(err, <-done)
	}

	return err
}
