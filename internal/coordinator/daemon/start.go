package daemon

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// ReadyFDEnv names the inherited file descriptor a spawned coordinator reports
// readiness on.
//
// It is an internal contract between `daemon start` and the `daemon serve` it
// launches, not a user-facing setting. A descriptor number travels in the
// environment because the child is the same binary and needs to know whether
// the descriptor it inherited is the readiness pipe or something the shell
// happened to leave open.
const ReadyFDEnv = "VEIL_DAEMON_READY_FD"

// readyLine is what a serving coordinator writes to the readiness pipe.
const readyLine = "ready"

// failPrefix marks a startup failure reported on the readiness pipe.
//
// A detached coordinator's standard error goes nowhere, so a start that fails
// has only two ways to reach the operator: its own log file, and this pipe.
// The pipe is the one that always exists — a failure in resolving paths, in
// creating the state directory, or in opening the log itself happens before
// there is a log to write to (an earlier review B4).
const failPrefix = "error: "

// maxReadyReport bounds what the parent will read from the readiness pipe, so
// a child that writes without end cannot make `daemon start` grow.
const maxReadyReport = 1 << 10

// startTimeout bounds how long `daemon start` waits for readiness.
//
// It has to cover a first-run database migration, which is the slowest thing
// startup does, while still failing rather than hanging if the child wedges.
const startTimeout = 30 * time.Second

// Start launches a detached coordinator and waits until it is serving.
//
// The readiness handshake is a pipe rather than polling the socket. Polling
// answers "is something listening" and nothing else: it cannot distinguish a
// coordinator that is still migrating from one that has already failed, and it
// cannot report why a failure happened. The pipe lets the child say ready, or
// say nothing and die with its error already in the log.
func Start(exe string, p paths.Paths) error {
	if exe == "" {
		var err error
		if exe, err = os.Executable(); err != nil {
			return fmt.Errorf("locate the veil binary: %w", err)
		}
	}
	if err := p.EnsureStateDir(); err != nil {
		return err
	}
	if err := p.EnsureRuntimeDir(); err != nil {
		return err
	}

	// A cheap pre-check so the common "it is already up" case reports that
	// plainly instead of through a failed lock acquisition in a child whose
	// output the user has to go find.
	if Probe(p.Socket) {
		return fmt.Errorf("%w (socket %s)", ErrAlreadyRunning, p.Socket)
	}

	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create readiness pipe: %w", err)
	}
	defer r.Close()

	cmd := exec.Command(exe, "daemon", "serve")
	cmd.Env = append(os.Environ(), ReadyFDEnv+"=3")
	cmd.ExtraFiles = []*os.File{w} // becomes fd 3 in the child
	// The coordinator outlives the shell that started it, so it gets its own
	// session: no controlling terminal, and no SIGHUP when that shell exits.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	// Standard streams are detached deliberately. The coordinator logs to its
	// own file; leaving them attached would interleave daemon output into an
	// interactive session and keep the terminal busy.
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, nil, nil

	if err := cmd.Start(); err != nil {
		w.Close()
		return fmt.Errorf("start coordinator: %w", err)
	}
	// The parent must drop its copy of the write end, or the read below never
	// sees EOF when the child dies without writing.
	w.Close()

	if err := awaitReady(r, p); err != nil {
		return err
	}
	// Release the child rather than waiting on it: it is detached and expected
	// to outlive this process. Not releasing would leave a zombie behind when
	// `veil daemon start` exits.
	return cmd.Process.Release()
}

// awaitReady reads the readiness line, or explains why it never came.
func awaitReady(r *os.File, p paths.Paths) error {
	if err := r.SetReadDeadline(time.Now().Add(startTimeout)); err != nil {
		return fmt.Errorf("set readiness deadline: %w", err)
	}

	// A partial line still counts: a child killed mid-write has told us as much
	// as it managed to, and discarding it would report a bare EOF instead.
	line, err := bufio.NewReader(io.LimitReader(r, maxReadyReport)).ReadString('\n')
	line = strings.TrimSpace(line)
	switch {
	case strings.HasPrefix(line, readyLine):
		return nil
	case strings.HasPrefix(line, failPrefix):
		return fmt.Errorf("coordinator failed to start: %s (see %s)",
			strings.TrimPrefix(line, failPrefix), p.LogFile())
	case errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("coordinator did not become ready within %s; see %s", startTimeout, p.LogFile())
	default:
		// EOF with nothing said: the child died without reaching the point
		// where it reports either outcome — a signal, or a panic before setup.
		return fmt.Errorf("coordinator exited before becoming ready; see %s", p.LogFile())
	}
}

// ReadyFileFromEnv returns the readiness pipe a parent passed in, or nil.
func ReadyFileFromEnv() *os.File {
	if os.Getenv(ReadyFDEnv) != "3" {
		return nil
	}
	return os.NewFile(3, "veil-daemon-ready")
}

// writeReady signals readiness and closes the pipe.
//
// Closing matters as much as writing: the parent distinguishes "ready" from
// "died" by whether it read the line before EOF, so a pipe left open in a
// coordinator that later fails would leave `daemon start` waiting for the full
// timeout instead of reporting the failure.
func writeReady(f *os.File) {
	_, _ = f.WriteString(readyLine + "\n")
	_ = f.Close()
}

// writeFailure reports a startup failure to the parent and closes the pipe.
func writeFailure(f *os.File, err error) {
	_, _ = f.WriteString(failPrefix + oneLine(err.Error()) + "\n")
	_ = f.Close()
}

// oneLine flattens an error message into a single bounded pipe line.
//
// The framing is line-based, so an embedded newline would truncate the report
// at the parent and leave the remainder to be misread as a second line.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	const maxMessage = maxReadyReport / 2
	if len(s) > maxMessage {
		// Cut on a byte boundary, then drop whatever rune that split.
		s = strings.ToValidUTF8(s[:maxMessage], "") + "..."
	}
	return s
}
