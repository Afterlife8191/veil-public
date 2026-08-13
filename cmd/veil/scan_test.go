package main

import (
	"testing"

	"github.com/Afterlife8191/veil-public/veil"
)

func TestCmdScanRejectsWatchWithJSON(t *testing.T) {
	root, err := veil.Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	err = cmdScan([]string{"--home", root, "--watch", "1s", "--json"})
	if err == nil {
		t.Fatal("expected --watch --json to be rejected")
	}
}

func TestCmdScanRejectsInvalidBoxGlob(t *testing.T) {
	root, err := veil.Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	err = cmdScan([]string{"--home", root, "--box", "["})
	if err == nil {
		t.Fatal("expected an invalid --box glob to error")
	}
}

func TestCmdScanRejectsNonPositiveWatchDuration(t *testing.T) {
	root, err := veil.Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{"0s", "-1s", "-30m"} {
		if err := cmdScan([]string{"--home", root, "--watch", d}); err == nil {
			t.Errorf("expected --watch %s to be rejected", d)
		}
	}
}

func TestCmdScanRunsCleanOnEmptyTree(t *testing.T) {
	root, err := veil.Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cmdScan([]string{"--home", root, "--json"}); err != nil {
		t.Fatal(err)
	}
}
