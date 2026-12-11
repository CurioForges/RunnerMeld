package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	rv1 "code.gitea.io/actions-proto-go/runner/v1"
	"connectrpc.com/connect"
	"gitea.com/gitea/act_runner/internal/app/poll"
	"gitea.com/gitea/act_runner/internal/app/run"
	"gitea.com/gitea/act_runner/internal/pkg/client"
	"gitea.com/gitea/act_runner/internal/pkg/config"
)

const version = "v0.6.1"

var allocation = regexp.MustCompile("^loc-[0-9a-f]{32}$")
var plainLabel = regexp.MustCompile("^[A-Za-z0-9_.-]{1,64}$")

type command struct {
	ID, Action, Slot string
	URL, Name, Token string
	Labels           []string
}
type fact struct {
	Phase    string `json:"phase,omitempty"`
	RunnerID int64  `json:"runner_id,omitempty"`
	Error    string `json:"error,omitempty"`
}
type slot struct {
	mu     sync.Mutex
	phase  string
	cancel context.CancelFunc
}
type worker struct {
	baseURL, secret, root, gitea, image string
	lock                                *os.File
	net                                 *http.Client
	cfg                                 *config.Config
	slots                               sync.Map
	threads                             chan struct{}
	capacity                            chan struct{}
}

func (w *worker) call(ctx context.Context, route string, input, output any) error {
	body, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.baseURL+"/resident/v1/"+route, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+w.secret)
	response, err := w.net.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("control HTTP %d", response.StatusCode)
	}
	if output == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(response.Body, 32<<10)).Decode(output)
}

func (w *worker) execute(ctx context.Context, c command) fact {
	if !allocation.MatchString(c.Slot) {
		return fact{Error: "invalid_slot"}
	}
	value, _ := w.slots.LoadOrStore(c.Slot, &slot{})
	s := value.(*slot)
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Join(w.root, c.Slot)
	file := filepath.Join(dir, ".runner")
	reg, err := config.LoadRegistration(file)
	switch c.Action {
	case "register":
		if _, err := os.Stat(filepath.Join(dir, "stop.intent")); !errors.Is(err, os.ErrNotExist) {
			return fact{Error: "registration_fenced"}
		}
		if c.URL != w.gitea || c.Name == "" || c.Token == "" || len(c.Labels) == 0 {
			return fact{Error: "invalid_registration"}
		}
		if reg != nil {
			if reg.Name != c.Name || reg.Address != c.URL || !reg.Ephemeral {
				return fact{Error: "identity_conflict"}
			}
			return fact{RunnerID: reg.ID}
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fact{Error: "identity_conflict"}
		}
		nativeLabels := make([]string, 0, len(c.Labels))
		for _, label := range c.Labels {
			if !plainLabel.MatchString(label) {
				return fact{Error: "invalid_label"}
			}
			nativeLabels = append(nativeLabels, label+":docker://"+w.image)
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			return fact{Error: "workspace_unavailable"}
		}
		// Create the intent before the external side effect. Never repeat an ambiguous registration.
		intent, err := os.OpenFile(filepath.Join(dir, "register.intent"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return fact{Error: "registration_unverified"}
		}
		if intent.Sync() != nil || intent.Close() != nil {
			return fact{Error: "registration_unverified"}
		}
		rq, cancel := context.WithTimeout(ctx, 7*time.Second)
		defer cancel()
		cli := client.New(w.gitea, false, "", "", version)
		result, err := cli.Register(rq, connect.NewRequest(&rv1.RegisterRequest{
			Name: c.Name, Token: c.Token, Version: version, AgentLabels: c.Labels, Labels: c.Labels, Ephemeral: true,
		}))
		if err != nil || result.Msg.GetRunner().GetId() <= 0 {
			return fact{Error: "registration_unverified"}
		}
		row := result.Msg.GetRunner()
		reg = &config.Registration{ID: row.GetId(), UUID: row.GetUuid(), Name: row.GetName(),
			Token: row.GetToken(), Address: c.URL, Labels: nativeLabels, Ephemeral: row.GetEphemeral()}
		tmp := filepath.Join(dir, "runner.tmp")
		if err := config.SaveRegistration(tmp, reg); err != nil {
			return fact{Error: "registration_unverified"}
		}
		if err := os.Chmod(tmp, 0600); err != nil {
			return fact{Error: "registration_unverified"}
		}
		if err := os.Rename(tmp, file); err != nil {
			return fact{Error: "registration_unverified"}
		}
		if !reg.Ephemeral || reg.Name != c.Name {
			return fact{Error: "identity_conflict"}
		}
		return fact{RunnerID: reg.ID}
	case "identity":
		if reg == nil {
			if !errors.Is(err, os.ErrNotExist) {
				return fact{Error: "identity_conflict"}
			}
			return fact{}
		}
		if reg.Name != c.Name || reg.Address != c.URL {
			return fact{Error: "identity_conflict"}
		}
		return fact{RunnerID: reg.ID}
	case "start":
		if s.phase == "running" || s.phase == "starting" {
			return fact{Phase: s.phase}
		}
		if _, err := os.Stat(filepath.Join(dir, "stop.intent")); !errors.Is(err, os.ErrNotExist) {
			return fact{Error: "start_fenced"}
		}
		if s.phase != "" || reg == nil || !reg.Ephemeral || reg.Address != w.gitea {
			return fact{Error: "start_unavailable"}
		}
		select {
		case w.capacity <- struct{}{}:
		default:
			return fact{Error: "capacity"}
		}
		marker, err := os.OpenFile(filepath.Join(dir, "start.intent"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			<-w.capacity
			return fact{Error: "start_unverified"}
		}
		if marker.Sync() != nil || marker.Close() != nil {
			<-w.capacity
			return fact{Error: "start_unverified"}
		}
		workctx, cancel := context.WithCancel(ctx)
		s.cancel, s.phase = cancel, "starting"
		go w.run(workctx, s, reg)
		return fact{Phase: "starting"}
	case "inspect":
		if s.phase != "" {
			return fact{Phase: s.phase}
		}
		if _, err := os.Stat(filepath.Join(dir, "start.intent")); err == nil {
			return fact{Phase: "exited"}
		} else if !errors.Is(err, os.ErrNotExist) {
			return fact{Error: "inspection_unavailable"}
		}
		return fact{Phase: "unknown"}
	case "stop", "fence":
		if c.Action == "fence" && s.cancel != nil {
			return fact{Phase: s.phase}
		}
		// Permanently withdraw this assignment, never the resident worker.
		if err := os.MkdirAll(dir, 0700); err != nil {
			return fact{Error: "workspace_unavailable"}
		}
		marker, err := os.OpenFile(filepath.Join(dir, "stop.intent"), os.O_WRONLY|os.O_CREATE, 0600)
		if err != nil {
			return fact{Error: "stop_unverified"}
		}
		if marker.Sync() != nil || marker.Close() != nil {
			return fact{Error: "stop_unverified"}
		}
		if s.cancel != nil {
			s.phase = "stopping"
			s.cancel()
		} else if _, err := os.Stat(filepath.Join(dir, "start.intent")); err == nil || s.phase == "exited" {
			s.phase = "exited"
		} else if errors.Is(err, os.ErrNotExist) {
			s.phase = "never_started"
		} else {
			return fact{Error: "stop_unverified"}
		}
		return fact{Phase: s.phase}
	case "cleanup":
		if s.cancel != nil {
			return fact{Error: "cleanup_busy"}
		}
		if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fact{Error: "cleanup_unavailable"}
		}
		// Keep the durable intents as fences; no credential remains in the allocation dir.
		return fact{}
	default:
		return fact{Error: "unsupported_operation"}
	}
}

func (w *worker) run(ctx context.Context, s *slot, reg *config.Registration) {
	defer func() {
		s.mu.Lock()
		<-w.capacity
		s.cancel()
		s.cancel = nil
		s.phase = "exited"
		s.mu.Unlock()
	}()
	if ctx.Err() != nil {
		return
	}
	cfg := *w.cfg
	cfg.Runner.Capacity = 1
	cfg.Runner.Envs = maps.Clone(cfg.Runner.Envs)
	cli := client.New(reg.Address, false, reg.UUID, reg.Token, version)
	runner := run.NewRunner(&cfg, reg, cli)
	labels := make([]string, 0, len(reg.Labels))
	for _, label := range reg.Labels {
		v, _, _ := strings.Cut(label, ":")
		labels = append(labels, v)
	}
	dctx, cancel := context.WithTimeout(ctx, 7*time.Second)
	_, err := runner.Declare(dctx, labels)
	cancel()
	if err != nil {
		return
	}
	p := poll.New(&cfg, cli, runner)
	s.mu.Lock()
	if ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	s.phase = "running"
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { defer close(done); p.PollOnce() }()
	select {
	case <-done:
	case <-ctx.Done():
	}
	wait, cancel := context.WithTimeout(context.Background(), cfg.Runner.ShutdownTimeout)
	defer cancel()
	_ = p.Shutdown(wait)
}

func newWorker(control, secret, root, instance, image, cfgPath, caPath string) (*worker, error) {
	base, err := url.Parse(control)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.Path != "" || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("invalid control endpoint")
	}
	upstream, err := url.Parse(instance)
	if err != nil || upstream.Scheme != "https" || upstream.User != nil || upstream.Host == "" || upstream.RawQuery != "" || upstream.Fragment != "" || image == "" || len(secret) < 32 {
		return nil, errors.New("invalid resident configuration")
	}
	cfg, err := config.LoadDefault(cfgPath)
	if err != nil {
		return nil, errors.New("cannot load native Runner config")
	}
	if cfg.Runner.Capacity < 1 || cfg.Runner.Capacity > 32 || cfg.Container.Privileged || cfg.Container.BindWorkdir {
		return nil, errors.New("unsupported resident Runner config")
	}
	disabled := false
	cfg.Cache.Enabled = &disabled
	certs := x509.NewCertPool()
	pem, err := os.ReadFile(caPath)
	if err != nil || !certs.AppendCertsFromPEM(pem) {
		return nil, errors.New("cannot load control CA")
	}
	if err = os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, "worker.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, errors.New("resident state already has a worker")
	}
	return &worker{lock: lock, baseURL: control, secret: secret, root: root, gitea: instance, image: image, cfg: cfg,
		net: &http.Client{Timeout: 4 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: certs, MinVersion: tls.VersionTLS12}}},
		threads: make(chan struct{}, 32), capacity: make(chan struct{}, cfg.Runner.Capacity)}, nil
}
func main() {
	key, err := os.ReadFile(os.Getenv("RM_RESIDENT_KEY_FILE"))
	if err != nil {
		log.Fatal("cannot load resident key")
	}
	w, err := newWorker(os.Getenv("RM_RESIDENT_CONTROL"), strings.TrimSpace(string(key)), os.Getenv("RM_RESIDENT_ROOT"),
		os.Getenv("RM_RESIDENT_GITEA"), os.Getenv("RM_RESIDENT_IMAGE"), os.Getenv("RM_RESIDENT_RUNNER_CONFIG"), os.Getenv("RM_RESIDENT_CA"))
	if err != nil {
		log.Fatal(err)
	}
	ctx, close := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer close()
	defer w.lock.Close()
	var active sync.Map
	lastFailure := false
	for ctx.Err() == nil {
		var commands []command
		err = w.call(ctx, "poll", struct{}{}, &commands)
		if err != nil && !lastFailure {
			log.Print("resident control not reachable")
		}
		lastFailure = err != nil
		for _, c := range commands {
			if _, seen := active.LoadOrStore(c.ID, true); seen {
				continue
			}
			select {
			case w.threads <- struct{}{}:
				go func() {
					defer func() { <-w.threads; active.Delete(c.ID) }()
					result := struct {
						ID   string
						Fact fact
					}{c.ID, w.execute(ctx, c)}
					until := time.Now().Add(15 * time.Second)
					for ctx.Err() == nil && time.Now().Before(until) {
						if w.call(ctx, "receipt", result, nil) == nil {
							break
						}
						time.Sleep(350 * time.Millisecond)
					}
				}()
			default:
				active.Delete(c.ID)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}
