package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"
	"unicode/utf16"
)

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

// stdioPeer speaks LSP to one child server over its stdin/stdout.
type stdioPeer struct {
	in      io.Writer
	wMu     sync.Mutex
	pendMu  sync.Mutex
	pending map[string]chan json.RawMessage
	next    int
}

func newStdioPeer(in io.Writer) *stdioPeer {
	return &stdioPeer{in: in, pending: make(map[string]chan json.RawMessage)}
}

func (p *stdioPeer) write(raw []byte) error {
	p.wMu.Lock()
	defer p.wMu.Unlock()
	return writeMessage(p.in, raw)
}

func (p *stdioPeer) notify(method string, params any) error {
	return p.write(marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params}))
}

func (p *stdioPeer) request(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	p.pendMu.Lock()
	p.next++
	id := fmt.Sprintf("proxy-%d", p.next)
	ch := make(chan json.RawMessage, 1)
	p.pending[id] = ch
	p.pendMu.Unlock()

	if err := p.write(marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})); err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-time.After(timeout):
		return nil, fmt.Errorf("timeout: %s", method)
	}
}

type swapState struct {
	peer     *stdioPeer
	language string

	docMu    sync.Mutex
	docs     map[string]docState
	versions map[string]int

	uriMu    sync.Mutex
	locks    map[string]*sync.Mutex
	queued   map[string][]queuedMsg
	swapping map[string]bool
	suppress map[string]time.Time
	pending  map[string]*revReq
	running  map[string]bool
	head     map[string]*headState
	warm     map[string]bool

	cacheMu sync.Mutex
	cache   map[string]json.RawMessage

	clientMu sync.Mutex
}

type docState struct {
	text    string
	version int
}

type queuedMsg struct {
	raw    []byte
	method string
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

func (s *swapState) lockFor(uri string) *sync.Mutex {
	s.uriMu.Lock()
	defer s.uriMu.Unlock()
	l, ok := s.locks[uri]
	if !ok {
		l = &sync.Mutex{}
		s.locks[uri] = l
	}
	return l
}

func (s *swapState) nextVersion(uri string) int {
	s.docMu.Lock()
	defer s.docMu.Unlock()
	v := s.versions[uri] + 1
	s.versions[uri] = v
	return v
}

func (s *swapState) sendChange(uri, text string) {
	_ = s.peer.notify("textDocument/didChange", map[string]any{
		"textDocument":   map[string]any{"uri": uri, "version": s.nextVersion(uri)},
		"contentChanges": []any{map[string]any{"text": text}},
	})
}

func (s *swapState) docText(uri string) (string, bool) {
	s.docMu.Lock()
	defer s.docMu.Unlock()
	d, ok := s.docs[uri]
	return d.text, ok
}

func (s *swapState) suppressed(uri string) bool {
	s.uriMu.Lock()
	defer s.uriMu.Unlock()
	until, ok := s.suppress[uri]
	return ok && time.Now().Before(until)
}

func (s *swapState) suppressFor(uri string, d time.Duration) {
	s.uriMu.Lock()
	s.suppress[uri] = time.Now().Add(d)
	s.uriMu.Unlock()
}

// withVersion rewrites a didOpen/didChange version to one the server has not
// seen yet: a swap bumps it, so the editor's own edits must stay above it.
func (s *swapState) withVersion(raw []byte) []byte {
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

func (s *swapState) rememberOpen(m *message) {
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
	s.docs[req.Params.TextDocument.URI] = docState{text: req.Params.TextDocument.Text, version: req.Params.TextDocument.Version}
	if req.Params.TextDocument.Version > s.versions[req.Params.TextDocument.URI] {
		s.versions[req.Params.TextDocument.URI] = req.Params.TextDocument.Version
	}
	s.docMu.Unlock()
}

func (s *swapState) rememberChange(m *message) {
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

func (s *swapState) forget(m *message) {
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

func revisionKey(uri string, position json.RawMessage, text string) string {
	sum := sha256.Sum256(append(append([]byte(uri+"|"), position...), text...))
	return hex.EncodeToString(sum[:])
}

// posLog is a request position for the log, short enough to scan by eye.
func posLog(position json.RawMessage) string {
	var p pos
	if json.Unmarshal(position, &p) == nil {
		return fmt.Sprintf("%d:%d", p.Line, p.Character)
	}
	return string(position)
}

func (s *swapState) replyRaw(id json.RawMessage, result json.RawMessage, errRaw json.RawMessage) {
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
	_ = writeMessage(os.Stdout, marshal(obj))
	s.clientMu.Unlock()
}

func (s *swapState) reply(id json.RawMessage, result any, errText string) {
	if errText != "" {
		s.replyRaw(id, nil, marshal(map[string]any{"code": -32000, "message": errText}))
		return
	}
	s.replyRaw(id, marshal(result), nil)
}

type revReq struct {
	id json.RawMessage
	p  revisionParams
}

// handleRevision debounces a file's revision requests: a burst of probes while
// the cursor sweeps keeps only the latest, so one analysis serves it instead of
// one swap per word.
func (s *swapState) handleRevision(id json.RawMessage, p revisionParams) {
	key := revisionKey(p.TextDocument.URI, p.Position, p.Text)
	s.cacheMu.Lock()
	if cached, ok := s.cache[key]; ok {
		s.cacheMu.Unlock()
		logf("cache %s pos=%s", p.TextDocument.URI, posLog(p.Position))
		s.replyRaw(id, cached, nil)
		return
	}
	s.cacheMu.Unlock()

	uri := p.TextDocument.URI
	s.uriMu.Lock()
	if old := s.pending[uri]; old != nil {
		s.reply(old.id, nil, "proxy: superseded")
	}
	s.pending[uri] = &revReq{id: id, p: p}
	start := !s.running[uri]
	if start {
		s.running[uri] = true
	}
	s.uriMu.Unlock()
	if start {
		go s.drain(uri)
	}
}

// drain waits out the cursor's movement, then runs the latest pending request
// and repeats while new ones arrive.
func (s *swapState) drain(uri string) {
	for {
		s.uriMu.Lock()
		cur := s.pending[uri]
		s.pending[uri] = nil
		if cur == nil {
			s.running[uri] = false
			s.uriMu.Unlock()
			return
		}
		s.uriMu.Unlock()
		s.runRevision(uri, cur.id, cur.p)
	}
}

// runRevision swaps the backend's document to the revision text, asks for the
// definition, and always restores the working copy before returning.
func (s *swapState) runRevision(uri string, id json.RawMessage, p revisionParams) {
	key := revisionKey(uri, p.Position, p.Text)
	s.cacheMu.Lock()
	if cached, ok := s.cache[key]; ok {
		s.cacheMu.Unlock()
		logf("cache %s pos=%s", uri, posLog(p.Position))
		s.replyRaw(id, cached, nil)
		return
	}
	s.cacheMu.Unlock()

	lock := s.lockFor(uri)
	lock.Lock()
	defer lock.Unlock()

	start := time.Now()
	s.uriMu.Lock()
	s.swapping[uri] = true
	s.uriMu.Unlock()
	s.suppressFor(uri, 10*time.Minute)

	sum := sha256.Sum256([]byte(p.Text))
	headHash := hex.EncodeToString(sum[:])

	_, open := s.docText(uri)
	s.uriMu.Lock()
	cur := s.head[uri]
	s.uriMu.Unlock()
	if cur == nil || cur.hash != headHash {
		if open {
			s.sendChange(uri, p.Text)
		} else {
			_ = s.peer.notify("textDocument/didOpen", map[string]any{
				"textDocument": map[string]any{"uri": uri, "languageId": s.language, "version": 1, "text": p.Text},
			})
			s.docMu.Lock()
			s.versions[uri] = 1
			s.docMu.Unlock()
		}
		s.setHead(uri, headHash)
	}

	resp, err := s.requestDefinitionRetrying(uri, p.Position)
	definition := time.Since(start)

	s.uriMu.Lock()
	s.swapping[uri] = false
	queued := s.queued[uri]
	delete(s.queued, uri)
	s.uriMu.Unlock()

	logf("swap %s pos=%s definition %.0fms total %.0fms queued=%d", uri, posLog(p.Position), definition.Seconds()*1000, time.Since(start).Seconds()*1000, len(queued))

	if err != nil {
		s.reply(id, nil, err.Error())
	} else {
		var parsed struct {
			Result json.RawMessage `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		_ = json.Unmarshal(resp, &parsed)
		if len(parsed.Error) > 0 {
			s.replyRaw(id, nil, parsed.Error)
		} else {
			// An empty answer is not a stable fact: the server may still be
			// importing the project. Cache only real targets.
			if len(parsed.Result) > 0 && string(parsed.Result) != "null" {
				s.cacheMu.Lock()
				if len(s.cache) > 512 {
					s.cache = make(map[string]json.RawMessage)
				}
				s.cache[key] = parsed.Result
				s.cacheMu.Unlock()
			}
			s.replyRaw(id, parsed.Result, nil)
		}
	}

	// A working-copy message arrived during the swap: it needs the working copy,
	// so restore before forwarding it. Otherwise keep HEAD warm.
	if len(queued) > 0 {
		s.restoreLocked(uri)
		for _, q := range queued {
			_ = s.peer.write(q.raw)
		}
	} else {
		s.armIdle(uri)
	}
}

type headState struct {
	hash  string
	timer *time.Timer
}

// setHead records that the backend's document for `uri` is the revision text.
func (s *swapState) setHead(uri, hash string) {
	s.uriMu.Lock()
	old := s.head[uri]
	s.head[uri] = &headState{hash: hash}
	s.uriMu.Unlock()
	if old != nil && old.timer != nil {
		old.timer.Stop()
	}
}

// restoreLocked puts the working copy back into the backend: the caller holds
// the URI's lock, so no client message can interleave.
func (s *swapState) restoreLocked(uri string) {
	s.uriMu.Lock()
	h := s.head[uri]
	s.head[uri] = nil
	s.uriMu.Unlock()
	if h == nil {
		return
	}
	if h.timer != nil {
		h.timer.Stop()
	}
	if text, open := s.docText(uri); open {
		s.sendChange(uri, text)
	} else {
		_ = s.peer.notify("textDocument/didClose", map[string]any{"textDocument": map[string]any{"uri": uri}})
	}
	s.suppressFor(uri, 700*time.Millisecond)
}

// restoreFor restores a URI that is currently a revision before a working-copy
// message is forwarded.
func (s *swapState) restoreFor(uri string) {
	s.uriMu.Lock()
	head := s.head[uri] != nil
	s.uriMu.Unlock()
	if !head {
		return
	}
	lock := s.lockFor(uri)
	lock.Lock()
	s.restoreLocked(uri)
	lock.Unlock()
}

// armIdle restores the working copy after a quiet spell, so a pane left on a
// revision does not keep the editor's document swapped forever.
func (s *swapState) armIdle(uri string) {
	s.uriMu.Lock()
	h := s.head[uri]
	s.uriMu.Unlock()
	if h == nil {
		return
	}
	if h.timer != nil {
		h.timer.Stop()
	}
	h.timer = time.AfterFunc(30*time.Second, func() {
		lock := s.lockFor(uri)
		lock.Lock()
		s.restoreLocked(uri)
		lock.Unlock()
	})
}

func (s *swapState) clearHead(uri string) {
	s.uriMu.Lock()
	h := s.head[uri]
	delete(s.head, uri)
	s.uriMu.Unlock()
	if h != nil && h.timer != nil {
		h.timer.Stop()
	}
}

// requestDefinitionRetrying asks for the definition and, while the answer is
// empty, asks again: the server may still be importing the project when the
// first probe arrives, and an empty answer would otherwise be cached as "no
// target" until the diff is reopened.
func (s *swapState) requestDefinitionRetrying(uri string, position json.RawMessage) (json.RawMessage, error) {
	// Retries are for a cold project (import still running). Once this file has
	// answered a real definition, an empty answer is the truth.
	attempts := 3
	s.uriMu.Lock()
	if s.warm[uri] {
		attempts = 1
	}
	s.uriMu.Unlock()
	var last json.RawMessage
	for attempt := 0; attempt < attempts; attempt++ {
		resp, err := s.peer.request("textDocument/definition", map[string]any{
			"textDocument": map[string]any{"uri": uri},
			"position":     position,
		}, 120*time.Second)
		if err != nil {
			return nil, err
		}
		last = resp
		var parsed struct {
			Result json.RawMessage `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		_ = json.Unmarshal(resp, &parsed)
		if len(parsed.Error) > 0 || (len(parsed.Result) > 0 && string(parsed.Result) != "null") {
			s.uriMu.Lock()
			s.warm[uri] = true
			s.uriMu.Unlock()
			return resp, nil
		}
		if attempt < attempts-1 {
			time.Sleep(400 * time.Millisecond)
		}
	}
	return last, nil
}

func runSwap(backend string, args []string, language string) {
	cmd := exec.Command(backend, args...)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	peer := newStdioPeer(in)
	s := &swapState{
		peer:     peer,
		language: language,
		docs:     make(map[string]docState),
		versions: make(map[string]int),
		locks:    make(map[string]*sync.Mutex),
		queued:   make(map[string][]queuedMsg),
		swapping: make(map[string]bool),
		suppress: make(map[string]time.Time),
		pending:  make(map[string]*revReq),
		running:  make(map[string]bool),
		head:     make(map[string]*headState),
		warm:     make(map[string]bool),
		cache:    make(map[string]json.RawMessage),
	}

	// Server -> client: responses to our internal requests are consumed here,
	// everything else (including server requests) goes to the editor. The
	// revision's own diagnostics are dropped.
	go func() {
		r := bufio.NewReader(out)
		for {
			m, err := readMessage(r)
			if err != nil {
				os.Exit(0)
			}
			if len(m.method) == 0 && len(m.id) > 0 {
				var id string
				if json.Unmarshal(m.id, &id) == nil {
					peer.pendMu.Lock()
					ch := peer.pending[id]
					delete(peer.pending, id)
					peer.pendMu.Unlock()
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
				if s.suppressed(params.TextDocument.URI) {
					continue
				}
			}
			s.clientMu.Lock()
			err = writeMessage(os.Stdout, m.raw)
			s.clientMu.Unlock()
			if err != nil {
				os.Exit(0)
			}
		}
	}()

	stdin := bufio.NewReader(os.Stdin)
	for {
		m, err := readMessage(stdin)
		if err != nil {
			break
		}
		switch m.method {
		case "textDocument/didOpen":
			s.rememberOpen(m)
		case "textDocument/didChange":
			s.rememberChange(m)
		case "textDocument/didClose":
			s.forget(m)
		case "openidea/revisionPrepare":
			var req struct {
				Params revisionParams `json:"params"`
			}
			if json.Unmarshal(m.raw, &req) == nil {
				s.reply(m.id, nil, "")
			} else {
				s.reply(m.id, nil, "proxy: bad prepare params")
			}
			continue
		case "openidea/revisionDefinition":
			var req struct {
				Params revisionParams `json:"params"`
			}
			if err := json.Unmarshal(m.raw, &req); err != nil {
				s.reply(m.id, nil, err.Error())
				continue
			}
			go s.handleRevision(m.id, req.Params)
			continue
		}

		raw := m.raw
		if m.method == "textDocument/didOpen" || m.method == "textDocument/didChange" {
			raw = s.withVersion(raw)
		}

		if uri := uriOf(m); uri != "" {
			// The backend holds the revision text: a working-copy message needs
			// the working copy back first (unless a swap is running, whose queue
			// restores before flushing).
			if m.method == "textDocument/didClose" {
				s.clearHead(uri)
			} else {
				s.uriMu.Lock()
				swapping := s.swapping[uri]
				s.uriMu.Unlock()
				if !swapping {
					s.restoreFor(uri)
				}
			}
			lock := s.lockFor(uri)
			if lock.TryLock() {
				err = peer.write(raw)
				lock.Unlock()
			} else {
				s.uriMu.Lock()
				swapping := s.swapping[uri]
				if swapping {
					s.queued[uri] = append(s.queued[uri], queuedMsg{raw: raw, method: m.method})
				}
				s.uriMu.Unlock()
				if !swapping {
					lock.Lock()
					err = peer.write(raw)
					lock.Unlock()
				}
			}
			if err != nil {
				break
			}
			continue
		}
		if err := peer.write(raw); err != nil {
			break
		}
	}
	_ = cmd.Process.Kill()
}
