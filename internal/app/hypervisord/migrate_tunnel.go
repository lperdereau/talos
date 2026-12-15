// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package hypervisord

// The tunnel a live migration travels through.
//
// libvirt and QEMU only speak UNIX sockets to it: on the source host the sockets of the migration
// directory, the same path on both hosts, are listeners of this service, and each connection they
// accept is carried through a TLS 1.3 connection of its own to the destination host, which connects
// it to the matching local socket: the QEMU daemon, qemu.sock for the memory, nbd.sock for the disks.
//
// The destination makes a certificate and a token for each preparation, and the caller hands them to
// the source over the Talos API: the source accepts that certificate only, and the destination
// serves a peer which presents the token only.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/siderolabs/talos/pkg/machinery/hypervisorhelpers"
)

const (
	// defaultMigrationBase holds the directory of each migration.
	defaultMigrationBase = "/run/libvirt/migration"

	// driverSocket, qemuSocket and disksSocket are the sockets of a migration directory.
	driverSocket = "driver.sock"
	qemuSocket   = "qemu.sock"
	disksSocket  = "nbd.sock"

	// tokenSize is the size of the secret of a migration, in bytes.
	tokenSize = 32

	// handshakeTimeout bounds the TLS handshake and the presentation of the token.
	handshakeTimeout = 10 * time.Second

	// maxSocketPath keeps socket paths within a UNIX socket address (108 bytes on Linux).
	maxSocketPath = 100

	// certificateSkew is the margin of the validity of the certificate around the window.
	certificateSkew = 5 * time.Minute
)

// streamKind says which socket a connection of the tunnel is for.
type streamKind byte

const (
	// streamControl carries the libvirt control connection to the QEMU daemon.
	streamControl streamKind = iota + 1
	// streamMemory carries the guest memory to the incoming QEMU.
	streamMemory
	// streamDisks carries the disks to the NBD server of the incoming QEMU, one connection for each disk.
	streamDisks
)

// tunnelStreams lists the streams of a migration and the socket each one is listened on, on the source.
var tunnelStreams = []struct {
	kind   streamKind
	socket string
}{
	{streamControl, driverSocket},
	{streamMemory, qemuSocket},
	{streamDisks, disksSocket},
}

// a valid name is a safe path element, but the path of the sockets also depends on the migration
// base, so its length is checked here.
func (s *Service) migrationDirectory(name string) (string, error) {
	if err := hypervisorhelpers.ValidateName(name); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid virtual machine name: %v", err)
	}

	dir := filepath.Join(s.migrationBase, name)

	if len(filepath.Join(dir, driverSocket)) > maxSocketPath {
		return "", status.Errorf(codes.InvalidArgument, "virtual machine name %q is too long to migrate", name)
	}

	return dir, nil
}

// QEMU does not run as root and its uid is not known here: it must reach the sockets of this service
// (source host) and create qemu.sock and nbd.sock (destination host), so the directory and the
// sockets are open to everyone, the directory with the sticky bit.
func makeMigrationDirectory(base, dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}

	if err := os.MkdirAll(base, 0o711); err != nil { //nolint:gosec
		return err
	}

	// unlike the creation, chmod is not subject to the umask, and it fixes a directory which was there
	if err := os.Chmod(base, 0o711); err != nil { //nolint:gosec
		return err
	}

	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}

	// not subject to the umask, unlike the creation
	return os.Chmod(dir, os.ModeSticky|0o777) //nolint:gosec
}

func removeMigrationDirectory(logger *zap.Logger, dir string) {
	if err := os.RemoveAll(dir); err != nil {
		logger.Warn("failed to remove the migration directory", zap.String("directory", dir), zap.Error(err))
	}
}

type tunnelIdentity struct {
	// certificate is the DER encoding of the certificate of the tunnel.
	certificate []byte
	token       []byte
	config      *tls.Config
}

func newTunnelIdentity(now time.Time) (*tunnelIdentity, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("error generating the key: %w", err)
	}

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, fmt.Errorf("error generating the serial number: %w", err)
	}

	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "talos-migration"},
		NotBefore:             now.Add(-certificateSkew),
		NotAfter:              now.Add(defaultIncomingWindow + certificateSkew),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("error creating the certificate: %w", err)
	}

	token := make([]byte, tokenSize)
	if _, err = rand.Read(token); err != nil {
		return nil, fmt.Errorf("error generating the token: %w", err)
	}

	return &tunnelIdentity{
		certificate: der,
		token:       token,
		config: &tls.Config{
			MinVersion:             tls.VersionTLS13,
			Certificates:           []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
			SessionTicketsDisabled: true,
		},
	}, nil
}

// migrationWindow is the listener of the tunnel on a destination, and the directory of the sockets it reaches.
type migrationWindow struct {
	listener net.Listener
	dir      string
	// expired says the window ran its time: the directory stays until the streams relayed end.
	expired bool
	// arrived says a memory or disks stream has been relayed: a migration came in.
	arrived bool
}

// openIncoming listens on an ephemeral TCP port for the length of the migration window.
func (s *Service) openIncoming(name, dir string, source netip.Addr) (int, *tunnelIdentity, error) {
	identity, err := newTunnelIdentity(time.Now())
	if err != nil {
		return 0, nil, err
	}

	// a previous window of the same virtual machine goes first: it owns the same directory
	s.endIncoming(name)

	if err = makeMigrationDirectory(s.migrationBase, dir); err != nil {
		return 0, nil, fmt.Errorf("error making the migration directory: %w", err)
	}

	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", ":0")
	if err != nil {
		removeMigrationDirectory(s.logger, dir)

		return 0, nil, err
	}

	opened := &migrationWindow{listener: listener, dir: dir}

	s.incomingMu.Lock()
	s.incoming[name] = opened
	s.incomingMu.Unlock()

	window, cancel := context.WithCancel(context.Background())
	timer := s.clock.AfterFunc(s.incomingWindow, cancel)

	go func() {
		<-window.Done()
		timer.Stop()
		s.closeIncomingWindow(name, opened)
	}()

	go func() {
		defer cancel()

		s.acceptIncoming(window, name, opened, source, identity)
	}()

	s.logger.Info("migration port open", zap.String("virtual_machine", name),
		zap.Stringer("source", source), zap.Stringer("address", listener.Addr()))

	return listener.Addr().(*net.TCPAddr).Port, identity, nil
}

func (s *Service) acceptIncoming(ctx context.Context, name string, opened *migrationWindow, source netip.Addr, identity *tunnelIdentity) {
	for {
		conn, err := opened.listener.Accept()
		if err != nil {
			return
		}

		peer, err := netip.ParseAddrPort(conn.RemoteAddr().String())
		if err != nil || peer.Addr().Unmap() != source {
			s.logger.Warn("refusing migration connection from another peer", zap.Stringer("peer", conn.RemoteAddr()))

			conn.Close() //nolint:errcheck

			continue
		}

		go s.serveIncoming(ctx, name, opened.dir, conn, identity)
	}
}

// serveIncoming serves one connection of the source host. It outlives the window, as a migration
// under way is not cut when the window ends: MigrateEnd cuts it.
func (s *Service) serveIncoming(ctx context.Context, name, dir string, conn net.Conn, identity *tunnelIdentity) {
	defer conn.Close() //nolint:errcheck

	if !s.trackRelayed(name, conn) {
		return
	}

	defer s.untrackRelayed(name, conn)

	tunnel := tls.Server(conn, identity.config)

	kind, err := authenticateStream(ctx, tunnel, identity.token)
	if err != nil {
		// neither the token nor the key is logged
		s.logger.Warn("refusing migration connection", zap.Stringer("peer", conn.RemoteAddr()), zap.Error(err))

		return
	}

	s.markStreamRelayed(context.WithoutCancel(ctx), name, kind)

	local, err := s.dialStream(ctx, dir, kind)
	if err != nil {
		s.logger.Warn("failed to reach the local socket of a migration stream", zap.Error(err))

		return
	}

	defer local.Close() //nolint:errcheck

	if !s.trackRelayed(name, local) {
		return
	}

	defer s.untrackRelayed(name, local)

	bridge(tunnel, local)
}

func authenticateStream(ctx context.Context, tunnel *tls.Conn, token []byte) (streamKind, error) {
	if err := tunnel.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return 0, err
	}

	if err := tunnel.HandshakeContext(ctx); err != nil {
		return 0, fmt.Errorf("error in the handshake: %w", err)
	}

	hello := make([]byte, tokenSize+1)
	if _, err := io.ReadFull(tunnel, hello); err != nil {
		return 0, fmt.Errorf("error reading the token: %w", err)
	}

	if subtle.ConstantTimeCompare(hello[:tokenSize], token) != 1 {
		return 0, errors.New("wrong token")
	}

	if err := tunnel.SetDeadline(time.Time{}); err != nil {
		return 0, err
	}

	kind := streamKind(hello[tokenSize])

	switch kind {
	case streamControl, streamMemory, streamDisks:
		return kind, nil
	default:
		return 0, fmt.Errorf("unknown stream %d", kind)
	}
}

func (s *Service) dialStream(ctx context.Context, dir string, kind streamKind) (net.Conn, error) {
	var socket string

	switch kind {
	case streamControl:
		return s.dialDaemon(ctx)
	case streamMemory:
		socket = qemuSocket
	case streamDisks:
		socket = disksSocket
	default:
		return nil, fmt.Errorf("unknown stream %d", kind)
	}

	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()

	return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, socket))
}

func bridge(a, b net.Conn) {
	var wg sync.WaitGroup

	wg.Add(2)

	go func() {
		defer wg.Done()

		io.Copy(b, a) //nolint:errcheck
		closeWrite(b)
	}()

	go func() {
		defer wg.Done()

		io.Copy(a, b) //nolint:errcheck
		closeWrite(a)
	}()

	wg.Wait()
}

func closeWrite(conn net.Conn) {
	if half, ok := conn.(interface{ CloseWrite() error }); ok {
		half.CloseWrite() //nolint:errcheck
	}
}

// trackRelayed records a relayed connection, so that ending the migration can cut it. It reports
// false when the migration ended already.
func (s *Service) trackRelayed(name string, conn net.Conn) bool {
	s.incomingMu.Lock()
	defer s.incomingMu.Unlock()

	if _, open := s.incoming[name]; !open {
		return false
	}

	if s.relayed[name] == nil {
		s.relayed[name] = map[net.Conn]struct{}{}
	}

	s.relayed[name][conn] = struct{}{}

	return true
}

func (s *Service) untrackRelayed(name string, conn net.Conn) {
	s.incomingMu.Lock()
	defer s.incomingMu.Unlock()

	delete(s.relayed[name], conn)

	if len(s.relayed[name]) == 0 {
		delete(s.relayed, name)

		if opened, ok := s.incoming[name]; ok && opened.arrived {
			go s.finishIncoming(name)
		}
	}

	s.removeExpiredWindow(name)
}

// endIncoming closes the listener and every relayed connection of a virtual machine, and removes the directory.
func (s *Service) endIncoming(name string) {
	s.incomingMu.Lock()
	defer s.incomingMu.Unlock()

	if opened, ok := s.incoming[name]; ok {
		opened.listener.Close() //nolint:errcheck
		removeMigrationDirectory(s.logger, opened.dir)
		delete(s.incoming, name)
	}

	for conn := range s.relayed[name] {
		conn.Close() //nolint:errcheck
	}
}

// closeIncomingWindow ends a window which ran its time, unless another one replaced it. A migration
// under way is not cut: its directory goes when the last stream ends.
func (s *Service) closeIncomingWindow(name string, opened *migrationWindow) {
	s.incomingMu.Lock()

	opened.listener.Close() //nolint:errcheck

	if s.incoming[name] != opened {
		s.incomingMu.Unlock()

		return
	}

	opened.expired = true
	arrived := opened.arrived

	s.removeExpiredWindow(name)
	s.incomingMu.Unlock()

	if !arrived {
		s.endIncomingStatus(name, hypervisorhelpers.VirtualMachineMigrationPhaseFailed,
			fmt.Sprintf("no migration arrived within %s", s.incomingWindow))
	}
}

func (s *Service) removeExpiredWindow(name string) {
	opened, ok := s.incoming[name]
	if !ok || !opened.expired || len(s.relayed[name]) > 0 {
		return
	}

	removeMigrationDirectory(s.logger, opened.dir)
	delete(s.incoming, name)
}

// sourceTunnel is the source side of a migration.
type sourceTunnel struct {
	logger    *zap.Logger
	dir       string
	endpoint  string
	token     []byte
	dialer    *tls.Dialer
	ctx       context.Context //nolint:containedctx
	cancel    context.CancelFunc
	listeners []net.Listener
	wg        sync.WaitGroup

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

func openSourceTunnel(ctx context.Context, logger *zap.Logger, dir, endpoint string, certificate, token []byte) (*sourceTunnel, error) {
	ctx, cancel := context.WithCancel(ctx)

	t := &sourceTunnel{
		logger:   logger,
		dir:      dir,
		endpoint: endpoint,
		token:    token,
		dialer: &tls.Dialer{
			NetDialer: &net.Dialer{},
			Config:    pinnedConfig(certificate),
		},
		ctx:    ctx,
		cancel: cancel,
		conns:  map[net.Conn]struct{}{},
	}

	if err := makeMigrationDirectory(filepath.Dir(dir), dir); err != nil {
		cancel()

		return nil, fmt.Errorf("error making the migration directory: %w", err)
	}

	for _, stream := range tunnelStreams {
		listener, err := t.listen(ctx, stream.socket)
		if err != nil {
			t.Close()

			return nil, err
		}

		t.listeners = append(t.listeners, listener)

		t.wg.Go(func() { t.accept(listener, stream.kind) })
	}

	return t, nil
}

// pinnedConfig accepts the certificate given, and none other: it was handed over through the Talos
// API, so there is no authority nor name to check.
func pinnedConfig(certificate []byte) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		// the certificate is checked against the pinned one instead
		InsecureSkipVerify: true, //nolint:gosec
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 || subtle.ConstantTimeCompare(state.PeerCertificates[0].Raw, certificate) != 1 {
				return errors.New("the destination does not present the expected certificate")
			}

			return nil
		},
	}
}

func (t *sourceTunnel) listen(ctx context.Context, socket string) (net.Listener, error) {
	path := filepath.Join(t.dir, socket)

	listener, err := (&net.ListenConfig{}).Listen(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("error listening on %s: %w", path, err)
	}

	if err = os.Chmod(path, 0o666); err != nil { //nolint:gosec
		listener.Close() //nolint:errcheck

		return nil, fmt.Errorf("error opening %s to QEMU: %w", path, err)
	}

	return listener, nil
}

func (t *sourceTunnel) accept(listener net.Listener, kind streamKind) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		t.wg.Go(func() { t.forward(conn, kind) })
	}
}

// track records a connection to close with the tunnel. It reports false when the tunnel is closed.
func (t *sourceTunnel) track(conn net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return false
	}

	t.conns[conn] = struct{}{}

	return true
}

func (t *sourceTunnel) untrack(conn net.Conn) {
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.conns, conn)
}

func (t *sourceTunnel) forward(local net.Conn, kind streamKind) {
	defer local.Close() //nolint:errcheck

	if !t.track(local) {
		return
	}

	defer t.untrack(local)

	remote, err := t.connect(kind)
	if err != nil {
		t.logger.Warn("failed to open a migration tunnel connection", zap.Error(err))

		return
	}

	defer remote.Close() //nolint:errcheck

	if !t.track(remote) {
		return
	}

	defer t.untrack(remote)

	bridge(local, remote)
}

func (t *sourceTunnel) connect(kind streamKind) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(t.ctx, handshakeTimeout)
	defer cancel()

	remote, err := t.dialer.DialContext(ctx, "tcp", t.endpoint)
	if err != nil {
		return nil, err
	}

	hello := append(append(make([]byte, 0, tokenSize+1), t.token...), byte(kind))

	if err = remote.SetWriteDeadline(time.Now().Add(handshakeTimeout)); err == nil {
		_, err = remote.Write(hello)
	}

	if err == nil {
		err = remote.SetWriteDeadline(time.Time{})
	}

	if err != nil {
		remote.Close() //nolint:errcheck

		return nil, fmt.Errorf("error presenting the token: %w", err)
	}

	return remote, nil
}

// Close closes the sockets and connections of the tunnel, and removes the migration directory.
func (t *sourceTunnel) Close() {
	t.cancel()

	t.mu.Lock()
	t.closed = true

	for conn := range t.conns {
		conn.Close() //nolint:errcheck
	}

	t.mu.Unlock()

	for _, listener := range t.listeners {
		listener.Close() //nolint:errcheck
	}

	t.wg.Wait()

	removeMigrationDirectory(t.logger, t.dir)
}
