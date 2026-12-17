package community

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// net/http does not wait for hijacked connections. Register before upgrading
// so even a client still waiting to send its first frame is accounted for.
type socketGroup struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func (g *socketGroup) upgrade(w http.ResponseWriter, r *http.Request) (*websocket.Conn, func()) {
	g.mu.Lock()
	if g.ctx.Err() != nil {
		g.mu.Unlock()
		problem(w, http.StatusServiceUnavailable, "Server is shutting down")
		return nil, nil
	}
	g.wg.Add(1)
	g.mu.Unlock()
	ws, err := (&websocket.Upgrader{HandshakeTimeout: 10 * time.Second}).Upgrade(w, r, nil)
	if err != nil {
		g.wg.Done()
		return nil, nil
	}
	stop := context.AfterFunc(g.ctx, func() { _ = ws.Close() })
	return ws, func() {
		stop()
		_ = ws.Close()
		g.wg.Done()
	}
}

// DrainSockets interrupts blocked reads and writes. The returned channel closes
// once all handlers have finished their deferred work, including audio writes.
func (a *App) DrainSockets() <-chan struct{} {
	g := &a.sockets
	g.mu.Lock()
	g.cancel()
	g.mu.Unlock()
	done := make(chan struct{})
	go func() { g.wg.Wait(); close(done) }()
	return done
}

// Give delayed Web history saves a day to claim a recording.
const archiveGrace = 24 * time.Hour

// MaintainArchives sweeps on startup and hourly, including on idle deployments.
func (a *App) MaintainArchives(ctx context.Context) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		if err := a.pruneArchives(ctx, time.Now()); err != nil {
			log.Printf("audio cleanup: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *App) pruneArchives(ctx context.Context, now time.Time) error {
	root := filepath.Join(a.cfg.DataDir, "audio")
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return nil
		}
		if !entry.IsDir() || !safeID.MatchString(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil || now.Sub(info.ModTime()) < archiveGrace {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		files, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		if err := a.removeOrphan(dir, entry.Name(), files); err != nil {
			log.Printf("remove audio archive: %v", err)
		}
	}
	return nil
}

// Serialize the final reference check and deletion with history saves.
// A single Web history record can span multiple relay sessions.
func (a *App) removeOrphan(dir, id string, files []os.DirEntry) error {
	// Do not recursively remove an operator's files, subdirectories or symlinks.
	for _, file := range files {
		kind, ok := strings.CutSuffix(file.Name(), ".wav")
		if !ok || !safeKind.MatchString(kind) || !file.Type().IsRegular() {
			return nil
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active[id] {
		return nil
	}
	for _, record := range a.state.Records {
		sessions, _ := record["sessionId"].(string)
		for _, sid := range strings.Split(sessions, ":") {
			if sid == id {
				return nil
			}
		}
	}
	for _, file := range files {
		if err := os.Remove(filepath.Join(dir, file.Name())); err != nil {
			return err
		}
	}
	return os.Remove(dir)
}
