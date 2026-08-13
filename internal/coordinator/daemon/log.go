package daemon

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// openLog attaches the coordinator's logger.
//
// A caller-supplied logger wins, which is what tests use. Otherwise the log
// goes to a 0600 file in the state directory rather than to standard error,
// because `daemon start` detaches the process and standard error would go
// nowhere. It is JSON so `daemon logs` can be read by a person and parsed by a
// tool without a second format.
//
// Nothing here may log a token, a provider credential, or an inherited
// environment value. The logger is passed down to the API layer, whose
// error path deliberately logs a correlation reference rather than a response
// body.
func (c *Coordinator) openLog() error {
	if c.opts.Logger != nil {
		c.log = c.opts.Logger
		return nil
	}

	path := c.paths.LogFile()
	if err := paths.EnsureDir(filepath.Dir(path)); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, paths.FileMode)
	if err != nil {
		return fmt.Errorf("open coordinator log: %w", err)
	}
	if err := paths.TightenPrivateFile(path); err != nil {
		f.Close()
		return err
	}
	c.logFile = f
	c.log = slog.New(slog.NewJSONHandler(f, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return nil
}
