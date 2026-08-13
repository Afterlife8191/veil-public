package daemon

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// dialProbeTimeout bounds the check for a live listener on an existing socket.
// It is short because the peer is on the same machine: a coordinator that is
// running accepts immediately, and one that is not fails immediately.
const dialProbeTimeout = 500 * time.Millisecond

// listen binds the private Unix socket.
//
// Phase 1 must not expose a TCP listener, which is enforced by there
// being no code path that could create one — the network is the literal
// constant "unix" and no address is configurable.
func (c *Coordinator) listen() (net.Listener, error) {
	if err := c.clearStaleSocket(); err != nil {
		return nil, err
	}

	ln, err := net.Listen("unix", c.paths.Socket)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", c.paths.Socket, err)
	}

	// net.Listen creates the socket honoring the process umask, so it may be
	// briefly more permissive than 0600. The window is covered by the runtime
	// directory itself: EnsureRuntimeDir verified it is a 0700 directory owned
	// by this user, so nothing else can reach the socket to connect during it.
	// The chmod then makes the socket's own mode match what the design requires, and
	// the verification afterwards refuses to serve if either assumption failed.
	if err := os.Chmod(c.paths.Socket, paths.FileMode); err != nil {
		ln.Close()
		return nil, fmt.Errorf("set mode on %s: %w", c.paths.Socket, err)
	}
	if err := paths.VerifyPrivateSocket(c.paths.Socket); err != nil {
		ln.Close()
		return nil, err
	}

	// Go's Unix listener unlinks the socket on Close by default. Teardown does
	// that itself, in a defined order relative to releasing the lock, so the
	// listener is told not to.
	if ul, ok := ln.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	return ln, nil
}

// clearStaleSocket removes a leftover socket from a coordinator that died
// without cleaning up.
//
// This runs only after the coordinator lock has been acquired, which is what
// makes it safe: holding the lock proves no other coordinator owns this state
// directory, so any socket still present belongs to a process that is gone.
// The checks below refuse everything that is not that case — a regular file, a
// directory, another user's socket, or a socket something is still listening
// on. Removing any of those would be destroying evidence at best.
func (c *Coordinator) clearStaleSocket() error {
	err := paths.VerifySocketOwner(c.paths.Socket)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("refusing to replace %s: %w", c.paths.Socket, err)
	}

	// Holding the lock says no coordinator is running. If something still
	// answers here, the two facts disagree, and guessing which is wrong by
	// unlinking a live socket is the guess with the worse failure mode.
	if conn, derr := net.DialTimeout("unix", c.paths.Socket, dialProbeTimeout); derr == nil {
		conn.Close()
		return fmt.Errorf("%w: a process is listening on %s while the lock is free",
			ErrAlreadyRunning, c.paths.Socket)
	}

	c.log.Info("removing stale socket", "socket", c.paths.Socket)
	if err := os.Remove(c.paths.Socket); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove stale socket %s: %w", c.paths.Socket, err)
	}
	return nil
}

// removeSocket unlinks the socket during teardown, tolerating its absence.
//
// It does nothing unless this coordinator bound the socket. Teardown also runs
// for a failed start, and the two failures that matter both leave a path this
// process must not touch: losing the lock race leaves the winner's live
// socket, and refusing a non-socket leaves whatever that file actually is.
func (c *Coordinator) removeSocket() {
	if c.paths.Socket == "" || !c.ownsSocket {
		return
	}
	if err := os.Remove(c.paths.Socket); err != nil && !errors.Is(err, fs.ErrNotExist) {
		c.log.Warn("could not remove socket", "socket", c.paths.Socket, "err", err)
	}
}

// Probe reports whether a coordinator is answering on the socket at path.
//
// It dials and gives up quickly rather than parsing a PID file, because the
// socket is the thing a client actually needs: a PID file can name a live
// process that is not serving, and a recycled PID can name a stranger.
func Probe(socket string) bool {
	conn, err := net.DialTimeout("unix", socket, dialProbeTimeout)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}
