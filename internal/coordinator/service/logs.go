package service

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// maxLogTailBytes bounds how far back Logs reads.
//
// The bound is on bytes rather than lines because a log file's size is the
// thing an attacker or a runaway component controls. Without it, `daemon logs
// --lines 5` on a multi-gigabyte file would read the whole file to find the
// last five lines.
const maxLogTailBytes = 1 << 20 // 1 MiB

// maxLogLines bounds how many lines one request may return.
const maxLogLines = 5000

// Logs returns the last n lines of the coordinator log.
//
// Reading is the coordinator's own job rather than the client's: the log lives
// in the 0700 state directory, and having the CLI open it directly would make
// a second reader of private state whose permissions nobody checks. It also
// keeps `daemon logs` working the same way whether or not the caller happens
// to share a filesystem view with the daemon.
func (c *Coordinator) Logs(n int) ([]string, error) {
	if c.logPath == "" {
		return nil, fmt.Errorf("%w: this coordinator is not logging to a file", ErrUnavailable)
	}
	if n <= 0 {
		n = 100
	}
	n = min(n, maxLogLines)

	if err := paths.VerifyPrivateFile(c.logPath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// Nothing has been logged yet. An empty log is a state, not a
			// failure, and reporting it as one would make `daemon logs` fail
			// on a freshly started coordinator.
			return nil, nil
		}
		return nil, err
	}

	f, err := os.Open(c.logPath)
	if err != nil {
		return nil, fmt.Errorf("read coordinator log: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat coordinator log: %w", err)
	}
	if offset := info.Size() - maxLogTailBytes; offset > 0 {
		if _, err := f.Seek(offset, 0); err != nil {
			return nil, fmt.Errorf("seek coordinator log: %w", err)
		}
	}

	// A ring of the last n lines: the file is read once, and memory is bounded
	// by n rather than by the file size.
	ring := make([]string, 0, n)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		if len(ring) == n {
			ring = ring[1:]
		}
		ring = append(ring, sc.Text())
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read coordinator log: %w", err)
	}
	return ring, nil
}
