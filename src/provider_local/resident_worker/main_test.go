package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFenceSurvivesRestart(t *testing.T) {
	const slot = "loc-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	root := t.TempDir()
	w := &worker{root: root}
	if got := w.execute(context.Background(), command{Action: "fence", Slot: slot}); got.Phase != "never_started" || got.Error != "" {
		t.Fatalf("fence = %+v", got)
	}
	restarted := &worker{root: root}
	if got := restarted.execute(context.Background(), command{Action: "start", Slot: slot}); got.Error != "start_fenced" {
		t.Fatalf("restarted start = %+v", got)
	}
	if got := restarted.execute(context.Background(), command{Action: "register", Slot: slot}); got.Error != "registration_fenced" {
		t.Fatalf("late register = %+v", got)
	}
	path := filepath.Join(root, slot, "stop.intent")
	if file, err := os.Stat(path); err != nil || file.Mode().Perm() != 0600 {
		t.Fatalf("invalid durable marker: %v", err)
	}
}

func TestCredentialDestinationsAndIsolation(t *testing.T) {
	root := t.TempDir()
	w := &worker{root: root, gitea: "https://trusted.example"}
	for _, cmd := range []command{
		{Action: "register", Slot: "../elsewhere", URL: w.gitea, Token: "token", Name: "test", Labels: []string{"local"}},
		{Action: "register", Slot: "loc-" + strings.Repeat("c", 32), URL: "https://other.example", Token: "token", Name: "test", Labels: []string{"local"}},
	} {
		if got := w.execute(context.Background(), cmd); got.Error == "" {
			t.Fatalf("accepted invalid command")
		}
	}
	rows, err := os.ReadDir(root)
	if err != nil || len(rows) != 0 {
		t.Fatalf("invalid request wrote into state: %v", err)
	}
}
