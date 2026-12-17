package community

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestCancelDiscardsRecording(t *testing.T) {
	dir := t.TempDir()
	app := testApp(t, dir)
	ws := dialCommunityStream(t, app, "demo")
	if err := ws.WriteMessage(websocket.BinaryMessage, make([]byte, 32000)); err != nil {
		t.Fatal(err)
	}
	if err := ws.WriteJSON(map[string]string{"type": "cancel"}); err != nil {
		t.Fatal(err)
	}
	waitForSlotsDrained(t, app)
	entries, err := os.ReadDir(filepath.Join(dir, "audio"))
	if len(entries) != 0 || (err != nil && !os.IsNotExist(err)) {
		t.Fatalf("unexpected archived recording: %v %v", entries, err)
	}
}

func TestPruneExpiredShares(t *testing.T) {
	dir := t.TempDir()
	app := testApp(t, dir)
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte(`{"records":{},"shares":{"expired":{},"live":{"expiresAt":"2099-01-01T00:00:00Z"}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	app = testApp(t, dir)
	check := func() {
		data, err := os.ReadFile(path)
		if err != nil || strings.Contains(string(data), "expired") || len(app.state.Shares) != 1 || app.state.Shares["live"].ExpiresAt.IsZero() {
			t.Errorf("unexpected shares: %s %v", data, err)
		}
	}
	check()
	app.state.Shares["expired"] = Share{}
	if err := app.save(); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestDrainPersistsRecording(t *testing.T) {
	dir := t.TempDir()
	app := testApp(t, dir)
	ws := dialCommunityStream(t, app, "demo")
	if err := ws.WriteMessage(websocket.BinaryMessage, make([]byte, 32000)); err != nil {
		t.Fatal(err)
	}
	for {
		var event struct{ Type string }
		if err := ws.ReadJSON(&event); err != nil {
			t.Fatal(err)
		}
		if event.Type == "audio_done" {
			break
		}
	}
	select {
	case <-app.DrainSockets():
	case <-time.After(3 * time.Second):
		t.Fatal("socket did not drain")
	}
	files, err := filepath.Glob(filepath.Join(dir, "audio", "*", "input.wav"))
	if err != nil || len(files) != 1 {
		t.Fatalf("missing recording: %v %v", files, err)
	}
	if data, err := os.ReadFile(files[0]); err != nil || len(data) != 32044 {
		t.Fatalf("incomplete WAV: %d bytes, %v", len(data), err)
	}
}

func TestPruneArchives(t *testing.T) {
	app := testApp(t, t.TempDir())
	now := time.Now()
	old := now.Add(-archiveGrace - time.Hour)
	live, history, recent, orphan := "cs-"+randomID(), "cs-"+randomID(), "cs-"+randomID(), "cs-"+randomID()
	app.active[live] = true
	app.state.Records["history"] = map[string]any{"sessionId": "first:" + history}
	root := filepath.Join(app.cfg.DataDir, "audio")
	foreign := "cs-" + randomID()
	dirs := map[string]time.Time{foreign: old, live: old, history: old, recent: now, orphan: old, "other": old}
	for name, stamp := range dirs {
		dir := filepath.Join(root, name)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "input.wav"), []byte("pcm"), 0600); err != nil {
			t.Fatal(err)
		}
		if name == foreign {
			if err := os.WriteFile(filepath.Join(dir, "notes.txt"), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chtimes(dir, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	if err := app.pruneArchives(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	for name := range dirs {
		_, err := os.Stat(filepath.Join(root, name, "input.wav"))
		if name == orphan && !os.IsNotExist(err) || name != orphan && err != nil {
			t.Errorf("archive %s: %v", name, err)
		}
	}
}
