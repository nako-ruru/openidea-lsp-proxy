package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
)

type message struct {
	method string
	id     json.RawMessage
	raw    []byte
}

func readMessage(r *bufio.Reader) (*message, error) {
	length := -1
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		lower := strings.ToLower(line)
		if strings.HasPrefix(lower, "content-length:") {
			fmt.Sscanf(strings.TrimSpace(line[len("content-length:"):]), "%d", &length)
		}
	}
	if length <= 0 {
		return nil, fmt.Errorf("missing Content-Length")
	}
	raw := make([]byte, length)
	if _, err := io.ReadFull(r, raw); err != nil {
		return nil, err
	}
	var obj struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	return &message{method: obj.Method, id: obj.ID, raw: raw}, nil
}

func writeMessage(w io.Writer, raw []byte) error {
	if _, err := fmt.Fprintf(w, "Content-Length: %d\r\n\r\n", len(raw)); err != nil {
		return err
	}
	_, err := w.Write(raw)
	return err
}

func marshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("{}")
	}
	return b
}

var logMu sync.Mutex

func logf(format string, args ...any) {
	dir := os.Getenv("TEMP")
	if dir == "" {
		dir = os.TempDir()
	}
	f, err := os.OpenFile(filepath.Join(dir, "lsp-proxy.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	logMu.Lock()
	defer logMu.Unlock()
	fmt.Fprintf(f, "%s %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}

type primary struct {
	cmd       *exec.Cmd
	in        io.WriteCloser
	out       *bufio.Reader
	sendMu    sync.Mutex
	pendMu    sync.Mutex
	pending   map[string]chan json.RawMessage
	next      int
	clientMu  *sync.Mutex
	clientOut io.Writer
	supMu     sync.Mutex
	suppress  map[string]time.Time
}

func startPrimary(command string, args []string, clientOut io.Writer, clientMu *sync.Mutex) (*primary, error) {
	cmd := exec.Command(command, args...)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &primary{
		cmd:       cmd,
		in:        in,
		out:       bufio.NewReader(out),
		pending:   make(map[string]chan json.RawMessage),
		clientOut: clientOut,
		clientMu:  clientMu,
		suppress:  make(map[string]time.Time),
	}
	go p.readLoop()
	return p, nil
}

// suppressed reports whether the URI's diagnostics are currently the revision's,
// not the working copy's: during the swap and briefly after the restore.
func (p *primary) suppressed(uri string) bool {
	p.supMu.Lock()
	defer p.supMu.Unlock()
	until, ok := p.suppress[uri]
	return ok && time.Now().Before(until)
}

func (p *primary) suppressUntil(uri string, d time.Duration) {
	p.supMu.Lock()
	p.suppress[uri] = time.Now().Add(d)
	p.supMu.Unlock()
}

func (p *primary) readLoop() {
	for {
		m, err := readMessage(p.out)
		if err != nil {
			return
		}
		if len(m.method) == 0 && len(m.id) > 0 {
			var id string
			if json.Unmarshal(m.id, &id) == nil {
				p.pendMu.Lock()
				ch := p.pending[id]
				delete(p.pending, id)
				p.pendMu.Unlock()
				if ch != nil {
					ch <- m.raw
					continue
				}
			}
		}
		if m.method == "textDocument/publishDiagnostics" {
			var params struct {
				TextDocument struct {
					URI string `json:"uri"`
				} `json:"textDocument"`
			}
			_ = json.Unmarshal(m.raw, &params)
			if p.suppressed(params.TextDocument.URI) {
				continue
			}
		}
		p.clientMu.Lock()
		_ = writeMessage(p.clientOut, m.raw)
		p.clientMu.Unlock()
	}
}

func (p *primary) sendRaw(raw []byte) error {
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	return writeMessage(p.in, raw)
}

func (p *primary) notify(method string, params any) error {
	return p.sendRaw(marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params}))
}

func (p *primary) request(method string, params any) (json.RawMessage, error) {
	p.pendMu.Lock()
	p.next++
	id := fmt.Sprintf("proxy-%d", p.next)
	ch := make(chan json.RawMessage, 1)
	p.pending[id] = ch
	p.pendMu.Unlock()

	raw := marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err := p.sendRaw(raw); err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-time.After(120 * time.Second):
		return nil, fmt.Errorf("timeout: %s", method)
	}
}

func (p *primary) stop() {
	if p != nil && p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
	}
}

type doc struct {
	text    string
	version int
}

type run struct {
	waiters []json.RawMessage
	resp    json.RawMessage
	err     string
	done    chan struct{}
}

type queuedMsg struct {
	raw    []byte
	method string
}

type state struct {
	p          *primary
	rootURI    string
	initParams json.RawMessage
	language   string

	docMu sync.Mutex
	docs  map[string]doc
	// versions is the last version the server has seen for a URI. The proxy
	// owns it: a revision swap and every client change go through it, so the
	// server never sees a version it already passed (which it would ignore).
	versions map[string]int

	uriMu    sync.Mutex
	locks    map[string]*sync.Mutex
	queued   map[string][]queuedMsg
	swapping map[string]bool

	runMu    sync.Mutex
	inflight map[string]*run

	clientOut io.Writer
	clientMu  *sync.Mutex
}

func (s *state) lockFor(uri string) *sync.Mutex {
	s.uriMu.Lock()
	defer s.uriMu.Unlock()
	l, ok := s.locks[uri]
	if !ok {
		l = &sync.Mutex{}
		s.locks[uri] = l
	}
	return l
}

func uriOf(m *message) string {
	var req struct {
		Params struct {
			TextDocument struct {
				URI string `json:"uri"`
			} `json:"textDocument"`
		} `json:"params"`
	}
	if json.Unmarshal(m.raw, &req) != nil {
		return ""
	}
	return req.Params.TextDocument.URI
}

// withVersion rewrites a didOpen/didChange version to one the server has not
// seen yet. gopls drops changes whose version is not newer than the document's,
// so a swap that bumps the version would otherwise make every later edit from
// the editor disappear.
func (s *state) withVersion(raw []byte) []byte {
	var msg map[string]json.RawMessage
	if json.Unmarshal(raw, &msg) != nil {
		return raw
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(msg["params"], &params) != nil {
		return raw
	}
	var td map[string]json.RawMessage
	if json.Unmarshal(params["textDocument"], &td) != nil {
		return raw
	}
	var uri string
	if json.Unmarshal(td["uri"], &uri) != nil || uri == "" {
		return raw
	}
	var clientVersion int
	_ = json.Unmarshal(td["version"], &clientVersion)

	s.docMu.Lock()
	v := s.versions[uri] + 1
	if clientVersion > v {
		v = clientVersion
	}
	s.versions[uri] = v
	s.docMu.Unlock()

	td["version"] = json.RawMessage(strconv.Itoa(v))
	params["textDocument"] = json.RawMessage(marshal(td))
	msg["params"] = json.RawMessage(marshal(params))
	return marshal(msg)
}

func (s *state) forward(raw []byte, method string) error {
	if method == "textDocument/didOpen" || method == "textDocument/didChange" {
		raw = s.withVersion(raw)
	}
	return s.p.sendRaw(raw)
}

func (s *state) sendChange(uri, text string) int {
	s.docMu.Lock()
	v := s.versions[uri] + 1
	s.versions[uri] = v
	s.docMu.Unlock()
	_ = s.p.notify("textDocument/didChange", map[string]any{
		"textDocument":   map[string]any{"uri": uri, "version": v},
		"contentChanges": []any{map[string]any{"text": text}},
	})
	return v
}

func (s *state) rememberOpen(m *message) {
	var req struct {
		Params struct {
			TextDocument struct {
				URI     string `json:"uri"`
				Version int    `json:"version"`
				Text    string `json:"text"`
			} `json:"textDocument"`
		} `json:"params"`
	}
	if json.Unmarshal(m.raw, &req) != nil {
		return
	}
	s.docMu.Lock()
	s.docs[req.Params.TextDocument.URI] = doc{text: req.Params.TextDocument.Text, version: req.Params.TextDocument.Version}
	if req.Params.TextDocument.Version > s.versions[req.Params.TextDocument.URI] {
		s.versions[req.Params.TextDocument.URI] = req.Params.TextDocument.Version
	}
	s.docMu.Unlock()
}

func (s *state) rememberChange(m *message) {
	var req struct {
		Params struct {
			TextDocument struct {
				URI     string `json:"uri"`
				Version int    `json:"version"`
			} `json:"textDocument"`
			ContentChanges []change `json:"contentChanges"`
		} `json:"params"`
	}
	if json.Unmarshal(m.raw, &req) != nil {
		return
	}
	s.docMu.Lock()
	defer s.docMu.Unlock()
	d, ok := s.docs[req.Params.TextDocument.URI]
	if !ok {
		return
	}
	for _, ch := range req.Params.ContentChanges {
		d.text = applyChange(d.text, ch)
	}
	d.version = req.Params.TextDocument.Version
	s.docs[req.Params.TextDocument.URI] = d
}

func (s *state) forget(m *message) {
	var req struct {
		Params struct {
			TextDocument struct {
				URI string `json:"uri"`
			} `json:"textDocument"`
		} `json:"params"`
	}
	if json.Unmarshal(m.raw, &req) != nil {
		return
	}
	uri := req.Params.TextDocument.URI
	s.docMu.Lock()
	delete(s.docs, uri)
	delete(s.versions, uri)
	s.docMu.Unlock()
}

type pos struct {
	Line      int `json:"line"`
	Character int `json:"character"`
}

type rng struct {
	Start pos `json:"start"`
	End   pos `json:"end"`
}

type change struct {
	Range *rng   `json:"range"`
	Text  string `json:"text"`
}

func offsetFor(u []uint16, p pos) int {
	line, i := 0, 0
	for ; i < len(u) && line < p.Line; i++ {
		if u[i] == '\n' {
			line++
		}
	}
	if line < p.Line {
		return len(u)
	}
	off := i + p.Character
	if off > len(u) {
		return len(u)
	}
	return off
}

func applyChange(text string, ch change) string {
	if ch.Range == nil {
		return ch.Text
	}
	u := utf16.Encode([]rune(text))
	start := offsetFor(u, ch.Range.Start)
	end := offsetFor(u, ch.Range.End)
	if start > end {
		start, end = end, start
	}
	out := make([]uint16, 0, len(u)-(end-start)+len(ch.Text))
	out = append(out, u[:start]...)
	out = append(out, utf16.Encode([]rune(ch.Text))...)
	out = append(out, u[end:]...)
	return string(utf16.Decode(out))
}

type revisionParams struct {
	TextDocument struct {
		URI string `json:"uri"`
	} `json:"textDocument"`
	Position json.RawMessage `json:"position"`
	Text     string          `json:"text"`
}

func (s *state) handleRevision(m *message) {
	var req struct {
		Params revisionParams `json:"params"`
	}
	if err := json.Unmarshal(m.raw, &req); err != nil {
		s.respond(m.id, nil, err.Error())
		return
	}
	p := req.Params
	uri := p.TextDocument.URI
	if uri == "" {
		s.respond(m.id, nil, "proxy: no document URI")
		return
	}
	sum := sha256.Sum256([]byte(p.TextDocument.URI + "|" + string(p.Position) + "|" + p.Text))
	key := hex.EncodeToString(sum[:])

	s.runMu.Lock()
	if r, ok := s.inflight[key]; ok {
		r.waiters = append(r.waiters, m.id)
		s.runMu.Unlock()
		return
	}
	r := &run{done: make(chan struct{})}
	s.inflight[key] = r
	s.runMu.Unlock()

	go s.runRevision(r, key, uri, p.Position, p.Text, m.id)
}

func (s *state) runRevision(r *run, key, uri string, position json.RawMessage, head string, clientID json.RawMessage) {
	defer func() {
		s.runMu.Lock()
		delete(s.inflight, key)
		s.runMu.Unlock()
		close(r.done)
	}()

	lock := s.lockFor(uri)
	lock.Lock()

	s.uriMu.Lock()
	s.swapping[uri] = true
	s.uriMu.Unlock()
	s.p.suppressUntil(uri, 10*time.Minute)

	start := time.Now()
	s.docMu.Lock()
	_, open := s.docs[uri]
	s.docMu.Unlock()

	logf("revision start uri=%s head_len=%d open=%v", uri, len(head), open)
	if open {
		s.sendChange(uri, head)
	} else {
		_ = s.p.notify("textDocument/didOpen", map[string]any{
			"textDocument": map[string]any{"uri": uri, "languageId": s.language, "version": 1, "text": head},
		})
		s.docMu.Lock()
		s.versions[uri] = 1
		s.docMu.Unlock()
	}
	logf("HEAD change sent %.1fms", ms(start))

	resp, err := s.p.request("textDocument/definition", map[string]any{
		"textDocument": map[string]any{"uri": uri},
		"position":     position,
	})
	logf("definition returned %.1fms err=%v", ms(start), err)

	// Restore the working copy (its latest text: edits made during the swap are
	// queued and already applied to the tracked document) before any queued
	// client message reaches the server.
	if open {
		s.docMu.Lock()
		latest := s.docs[uri].text
		s.docMu.Unlock()
		s.sendChange(uri, latest)
	} else {
		_ = s.p.notify("textDocument/didClose", map[string]any{"textDocument": map[string]any{"uri": uri}})
	}
	s.p.suppressUntil(uri, 700*time.Millisecond)
	logf("restore sent %.1fms", ms(start))

	s.uriMu.Lock()
	s.swapping[uri] = false
	pending := s.queued[uri]
	delete(s.queued, uri)
	s.uriMu.Unlock()
	for _, q := range pending {
		if err := s.forward(q.raw, q.method); err != nil {
			break
		}
	}
	if len(pending) > 0 {
		logf("flushed %d queued messages for %s at %.1fms", len(pending), uri, ms(start))
	}
	lock.Unlock()

	if err != nil {
		r.err = err.Error()
		s.respond(clientID, nil, r.err)
		for _, id := range r.waiters {
			s.respond(id, nil, r.err)
		}
		return
	}
	var parsed struct {
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	_ = json.Unmarshal(resp, &parsed)
	if len(parsed.Error) > 0 {
		r.err = string(parsed.Error)
		s.respondRaw(clientID, nil, parsed.Error)
		for _, id := range r.waiters {
			s.respondRaw(id, nil, parsed.Error)
		}
		return
	}
	r.resp = parsed.Result
	s.respondRaw(clientID, parsed.Result, nil)
	for _, id := range r.waiters {
		s.respondRaw(id, parsed.Result, nil)
	}
}

func ms(t time.Time) float64 { return time.Since(t).Seconds() * 1000 }

func (s *state) respond(id json.RawMessage, result any, errText string) {
	if errText != "" {
		s.respondRaw(id, nil, marshal(map[string]any{"code": -32000, "message": errText}))
		return
	}
	s.respondRaw(id, marshal(result), nil)
}

func (s *state) respondRaw(id json.RawMessage, result json.RawMessage, errRaw json.RawMessage) {
	obj := map[string]any{"jsonrpc": "2.0"}
	if len(id) > 0 {
		obj["id"] = json.RawMessage(id)
	}
	if len(errRaw) > 0 {
		obj["error"] = json.RawMessage(errRaw)
	} else {
		obj["result"] = json.RawMessage(result)
	}
	s.clientMu.Lock()
	_ = writeMessage(s.clientOut, marshal(obj))
	s.clientMu.Unlock()
}

func main() {
	backend := flag.String("backend", "", "path to the real language server")
	args := flag.String("args", "", "space-separated arguments for the backend")
	language := flag.String("language", "go", "languageId for revision documents")
	flag.Parse()
	if *backend == "" {
		fmt.Fprintln(os.Stderr, "usage: lsp-proxy -backend <command> [-args <args>] [-language <id>]")
		os.Exit(2)
	}
	backendArgs := []string{}
	if *args != "" {
		backendArgs = strings.Fields(*args)
	}

	var clientMu sync.Mutex
	p, err := startPrimary(*backend, backendArgs, os.Stdout, &clientMu)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	s := &state{
		p:         p,
		language:  *language,
		docs:      make(map[string]doc),
		versions:  make(map[string]int),
		locks:     make(map[string]*sync.Mutex),
		queued:    make(map[string][]queuedMsg),
		swapping:  make(map[string]bool),
		inflight:  make(map[string]*run),
		clientOut: os.Stdout,
		clientMu:  &clientMu,
	}

	r := bufio.NewReader(os.Stdin)
	for {
		m, err := readMessage(r)
		if err != nil {
			break
		}
		switch m.method {
		case "initialize":
			var req struct {
				Params json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(m.raw, &req)
			s.initParams = req.Params
			var params struct {
				RootURI string `json:"rootUri"`
			}
			_ = json.Unmarshal(req.Params, &params)
			s.rootURI = params.RootURI
		case "textDocument/didOpen":
			s.rememberOpen(m)
		case "textDocument/didChange":
			s.rememberChange(m)
		case "textDocument/didClose":
			s.forget(m)
		case "openidea/revisionDefinition":
			s.handleRevision(m)
			continue
		}

		// A client message for the document whose text is currently HEAD waits
		// until the working copy is restored; everything else goes straight on,
		// so one slow revision never stalls the editor.
		if uri := uriOf(m); uri != "" {
			lock := s.lockFor(uri)
			if lock.TryLock() {
				err = s.forward(m.raw, m.method)
				lock.Unlock()
			} else {
				s.uriMu.Lock()
				swapping := s.swapping[uri]
				if swapping {
					s.queued[uri] = append(s.queued[uri], queuedMsg{raw: m.raw, method: m.method})
				}
				s.uriMu.Unlock()
				if !swapping {
					// The swap is restoring right now: one short wait, then in order.
					lock.Lock()
					err = s.forward(m.raw, m.method)
					lock.Unlock()
				}
			}
			if err != nil {
				break
			}
			continue
		}

		if err := s.forward(m.raw, m.method); err != nil {
			break
		}
	}
	p.stop()
}
