package auth

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// stateDir builds a private directory shaped like the real state directory,
// so permission checks exercise the same code the daemon will.
func stateDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "veil")
	if err := paths.EnsureDir(dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestCreateWritesAPrivateToken(t *testing.T) {
	path := filepath.Join(stateDir(t), "owner.token")
	o, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := paths.VerifyPrivateFile(path); err != nil {
		t.Fatalf("token file is not private: %v", err)
	}
	if o.Token().IsZero() {
		t.Fatal("created token is empty")
	}
	if gen, ok := o.Verify(o.Token().Reveal()); !ok || gen != 1 {
		t.Fatalf("Verify(current) = (%d, %v), want (1, true)", gen, ok)
	}
}

func TestCreateRefusesToOverwrite(t *testing.T) {
	path := filepath.Join(stateDir(t), "owner.token")
	first, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Create(path); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second Create = %v, want os.ErrExist", err)
	}
	// The original must be untouched: silently replacing it would invalidate
	// the token a running coordinator already handed out.
	again, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if again.Token().Reveal() != first.Token().Reveal() {
		t.Fatal("a refused Create still changed the token on disk")
	}
}

func TestLoadRejectsUnsafeAndMalformedFiles(t *testing.T) {
	dir := stateDir(t)

	t.Run("missing", func(t *testing.T) {
		_, err := Load(filepath.Join(dir, "absent.token"))
		if !errors.Is(err, ErrNoToken) {
			t.Fatalf("Load(missing) = %v, want ErrNoToken", err)
		}
	})

	t.Run("group readable", func(t *testing.T) {
		path := filepath.Join(dir, "loose.token")
		if err := os.WriteFile(path, []byte(strings.Repeat("a", 43)+"\n"), 0o640); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); !errors.Is(err, paths.ErrUnsafePath) {
			t.Fatalf("Load(0640) = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("malformed contents", func(t *testing.T) {
		for name, body := range map[string]string{
			"empty":      "",
			"whitespace": "   \n\t\n",
			"too short":  "abc",
			"bad bytes":  strings.Repeat("a", 20) + "!!" + strings.Repeat("b", 20),
			"newline in": strings.Repeat("a", 20) + "\n" + strings.Repeat("b", 20),
		} {
			t.Run(name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "t.token")
				if err := os.WriteFile(path, []byte(body), paths.FileMode); err != nil {
					t.Fatal(err)
				}
				if _, err := Load(path); !errors.Is(err, ErrMalformedToken) {
					t.Fatalf("Load(%q) = %v, want ErrMalformedToken", body, err)
				}
			})
		}
	})
}

func TestLoadOrCreateIsStable(t *testing.T) {
	path := filepath.Join(stateDir(t), "owner.token")
	first, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	second, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	if first.Token().Reveal() != second.Token().Reveal() {
		t.Fatal("LoadOrCreate minted a second token over an existing one")
	}
}

func TestVerifyRejectsEverythingButTheCurrentToken(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}
	current := o.Token().Reveal()

	for name, presented := range map[string]string{
		"empty":          "",
		"different":      strings.Repeat("z", len(current)),
		"prefix":         current[:len(current)-1],
		"suffix":         current + "x",
		"whitespace pad": " " + current,
	} {
		t.Run(name, func(t *testing.T) {
			if _, ok := o.Verify(presented); ok {
				t.Fatalf("Verify(%q-shaped value) accepted", name)
			}
		})
	}
}

// TestRotateInvalidatesTheOldTokenAtomically covers acceptance scenario 28's
// storage half: a new token is durably installed, the old one stops working
// immediately, and the file on disk agrees with the in-memory verifier.
func TestRotateInvalidatesTheOldTokenAtomically(t *testing.T) {
	path := filepath.Join(stateDir(t), "owner.token")
	o, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	old := o.Token().Reveal()

	rotation, err := o.Rotate()
	if err != nil {
		t.Fatal(err)
	}
	if rotation.Generation != 2 {
		t.Fatalf("generation after one rotation = %d, want 2", rotation.Generation)
	}
	if rotation.DurabilityWarning != nil {
		t.Fatalf("healthy rotation reported a durability warning: %v", rotation.DurabilityWarning)
	}

	fresh := o.Token().Reveal()
	if fresh == old {
		t.Fatal("rotation reused the previous token")
	}
	if _, ok := o.Verify(old); ok {
		t.Fatal("the superseded token still authenticates")
	}
	if g, ok := o.Verify(fresh); !ok || g != 2 {
		t.Fatalf("Verify(new) = (%d, %v), want (2, true)", g, ok)
	}

	// Disk and memory must agree, or a restarted coordinator would hand out a
	// token its own clients cannot use.
	onDisk, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if onDisk.Token().Reveal() != fresh {
		t.Fatal("the rotated token was not the one written to disk")
	}
	if err := paths.VerifyPrivateFile(path); err != nil {
		t.Fatalf("rotated token file is not private: %v", err)
	}
}

// TestRotateLeavesNoStrayTemporaryFile guards the atomic-replacement mechanic:
// the replacement is written beside the target and renamed over it, and no
// readable copy of either token may be left behind in the state directory.
func TestRotateLeavesNoStrayTemporaryFile(t *testing.T) {
	dir := stateDir(t)
	o, err := Create(filepath.Join(dir, "owner.token"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Rotate(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "owner.token" {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("state directory holds %v, want only owner.token", names)
	}
}

// TestRotateCancelsOlderStreamsOnly is the review's stream half: connections
// established with the superseded token are closed, and one that authenticated
// against the new generation survives.
func TestRotateCancelsOlderStreamsOnly(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}

	oldCtx, oldCancel := context.WithCancelCause(context.Background())
	releaseOld := o.RegisterStream(o.Generation(), oldCancel)
	defer releaseOld()

	if _, err := o.Rotate(); err != nil {
		t.Fatal(err)
	}

	newCtx, newCancel := context.WithCancelCause(context.Background())
	releaseNew := o.RegisterStream(o.Generation(), newCancel)
	defer releaseNew()

	select {
	case <-oldCtx.Done():
		if cause := context.Cause(oldCtx); !errors.Is(cause, ErrTokenRotated) {
			t.Fatalf("old stream cancelled with %v, want ErrTokenRotated", cause)
		}
	default:
		t.Fatal("the stream authenticated with the superseded token is still open")
	}

	select {
	case <-newCtx.Done():
		t.Fatal("a stream authenticated after rotation was cancelled")
	default:
	}
}

// TestCancelBeforeSparesTheGenerationThatCaused It pins the comparison in
// cancelBefore, which the end-to-end rotation test cannot reach.
//
// Rotation switches the token and then cancels superseded streams. In between,
// a request that authenticated against the *new* generation may register. That
// stream must survive: it holds a valid token, and closing it would make every
// rotation randomly kill whichever client happened to reconnect first. The
// boundary is therefore strictly-less-than, and this exercises it directly
// because a registration made after Rotate returns is never compared at all.
func TestCancelBeforeSparesTheGenerationThatCausedIt(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}

	oldCtx, oldCancel := context.WithCancelCause(context.Background())
	defer oldCancel(nil)
	defer o.RegisterStream(1, oldCancel)()

	racingCtx, racingCancel := context.WithCancelCause(context.Background())
	defer racingCancel(nil)
	defer o.RegisterStream(2, racingCancel)()

	o.cancelBefore(2)

	select {
	case <-oldCtx.Done():
	default:
		t.Fatal("a stream from generation 1 survived a cancellation for generation 2")
	}
	select {
	case <-racingCtx.Done():
		t.Fatal("a stream authenticated at generation 2 was cancelled by the rotation that produced it")
	default:
	}
}

// TestRegisteringAStaleGenerationIsCancelledImmediately is the an earlier review:
// a stream that authenticated at generation N and registered after the
// rotation to N+1 had already swept the registry stayed open with a token that
// was supposed to be dead.
//
// A stream authenticates in requireOwner and registers several statements
// later in the handler — after resolving the channel and decoding the cursor.
// This reproduces that gap deterministically by doing the two halves in order
// with the rotation in between, which is exactly the interleaving the sweep
// alone cannot see.
func TestRegisteringAStaleGenerationIsCancelledImmediately(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}

	// The handler's first half: authenticate, and hold the generation.
	authenticated, ok := o.Verify(o.Token().Reveal())
	if !ok {
		t.Fatal("the current token did not verify")
	}

	// The whole rotation completes in the gap, sweep included.
	if _, err := o.Rotate(); err != nil {
		t.Fatal(err)
	}

	// The handler's second half, resumed against a token that no longer exists.
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	release := o.RegisterStream(authenticated, cancel)
	defer release()

	select {
	case <-ctx.Done():
		if cause := context.Cause(ctx); !errors.Is(cause, ErrTokenRotated) {
			t.Fatalf("stale stream cancelled with %v, want ErrTokenRotated", cause)
		}
	default:
		t.Fatal("a stream authenticated with the superseded token registered and stayed open")
	}
	if got := o.StreamCount(); got != 0 {
		t.Fatalf("StreamCount after a refused registration = %d, want 0", got)
	}
}

// TestRotationSurvivesAnUnconfirmedDirectorySync is the an earlier review.
//
// The rename is what makes the new token live; the directory fsync only makes
// it survive a power failure. Treating a failure of the second as a failure of
// the first left the file holding the new token while the daemon still
// verified against the old one — every fresh client rejected, and the
// credential the operator asked to revoke still valid. The rotation must
// therefore take effect and the durability problem must be reported alongside
// it, not instead of it.
func TestRotationSurvivesAnUnconfirmedDirectorySync(t *testing.T) {
	path := filepath.Join(stateDir(t), "owner.token")
	o, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	old := o.Token().Reveal()

	syncFailure := errors.New("injected directory sync failure")
	o.syncDir = func(string) error { return syncFailure }

	rotation, err := o.Rotate()
	if err != nil {
		t.Fatalf("a rotation that reached the rename must not report failure: %v", err)
	}
	if rotation.Generation != 2 {
		t.Fatalf("generation = %d, want 2", rotation.Generation)
	}
	if !errors.Is(rotation.DurabilityWarning, ErrDurabilityUnconfirmed) ||
		!errors.Is(rotation.DurabilityWarning, syncFailure) {
		t.Fatalf("durability warning = %v, want one wrapping both sentinels", rotation.DurabilityWarning)
	}

	// The property that matters: disk and memory name the same live token.
	onDisk, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if onDisk.Token().Reveal() != o.Token().Reveal() {
		t.Fatal("the token on disk is not the one the daemon verifies against")
	}
	if _, ok := o.Verify(old); ok {
		t.Fatal("the superseded token still authenticates after an unconfirmed sync")
	}
	if _, ok := o.Verify(onDisk.Token().Reveal()); !ok {
		t.Fatal("the token a fresh client would read is rejected by the daemon")
	}
}

// TestRotationBeforeTheRenameLeavesTheOldTokenInForce is the other side of B3:
// the pre-rename failure path must still be reported as a failure, or the fix
// above would have turned every rotation error into a silent success.
func TestRotationBeforeTheRenameLeavesTheOldTokenInForce(t *testing.T) {
	dir := stateDir(t)
	path := filepath.Join(dir, "owner.token")
	o, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	old := o.Token().Reveal()

	// A read-only directory fails the temporary-file create, which is the
	// earliest step and well before anything is renamed.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, paths.DirMode) })

	if _, err := o.Rotate(); err == nil {
		t.Fatal("a rotation that never reached the rename reported success")
	}
	if o.Generation() != 1 {
		t.Fatalf("generation = %d after a failed rotation, want 1", o.Generation())
	}
	if _, ok := o.Verify(old); !ok {
		t.Fatal("a failed rotation invalidated the token it failed to replace")
	}
}

func TestReleaseDeregistersAStream(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}
	_, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	release := o.RegisterStream(o.Generation(), cancel)
	if got := o.StreamCount(); got != 1 {
		t.Fatalf("StreamCount after register = %d, want 1", got)
	}
	release()
	if got := o.StreamCount(); got != 0 {
		t.Fatalf("StreamCount after release = %d, want 0", got)
	}
}

// TestConcurrentVerifyDuringRotation is the race-detector case for the
// authentication write lock: verification must never observe a half-installed
// token, and after rotation returns, only the new token may authenticate.
func TestConcurrentVerifyDuringRotation(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}
	old := o.Token().Reveal()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Whichever generation answers, a match must report a
				// generation and a non-match must report zero.
				if gen, ok := o.Verify(old); ok && gen == 0 {
					t.Error("Verify accepted a token but reported generation 0")
				}
			}
		}()
	}
	for range 20 {
		if _, err := o.Rotate(); err != nil {
			t.Error(err)
			break
		}
	}
	close(stop)
	wg.Wait()

	if _, ok := o.Verify(old); ok {
		t.Fatal("the original token still authenticates after 20 rotations")
	}
	if gen := o.Generation(); gen != 21 {
		t.Fatalf("generation after 20 rotations = %d, want 21", gen)
	}
}

// TestTokenFormattingIsRedacted is the non-disclosure guard scenario 28 asks
// for: the token must not be recoverable from ordinary formatting, which is
// how a secret reaches a log line.
func TestTokenFormattingIsRedacted(t *testing.T) {
	o, err := Create(filepath.Join(stateDir(t), "owner.token"))
	if err != nil {
		t.Fatal(err)
	}
	tok := o.Token()
	raw := tok.Reveal()

	for _, rendered := range []string{
		fmt.Sprint(tok),
		fmt.Sprintf("%v", tok),
		fmt.Sprintf("%s", tok),
		fmt.Sprintf("%#v", tok),
		fmt.Sprintf("%+v", struct{ T Token }{tok}),
	} {
		if strings.Contains(rendered, raw) {
			t.Fatalf("formatted token exposed the secret: %q", rendered)
		}
	}
}

// TestMalformedTokenErrorDoesNotEchoTheFile keeps a diagnostic from becoming a
// disclosure: a file that is nearly a valid token must not have its contents
// quoted into the error.
func TestMalformedTokenErrorDoesNotEchoTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.token")
	body := strings.Repeat("a", 40) + "!"
	if err := os.WriteFile(path, []byte(body), paths.FileMode); err != nil {
		t.Fatal(err)
	}
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected a malformed-token error")
	}
	if strings.Contains(err.Error(), body) {
		t.Fatalf("error echoed the file contents: %v", err)
	}
}

func TestFromValueCannotRotate(t *testing.T) {
	o, err := FromValue(strings.Repeat("a", 43))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Rotate(); err == nil {
		t.Fatal("a client-side owner with no backing file must refuse to rotate")
	}
}
