package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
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

type backend struct {
	cmd     *exec.Cmd
	in      io.WriteCloser
	out     *bufio.Reader
	mu      sync.Mutex
	next    int
	pending map[int]chan json.RawMessage
}

func startBackend(command string, args []string, internal bool) (*backend, error) {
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
	b := &backend{cmd: cmd, in: in, out: bufio.NewReader(out), pending: make(map[int]chan json.RawMessage)}
	if internal {
		go b.readLoop()
	}
	return b, nil
}

func (b *backend) readLoop() {
	for {
		m, err := readMessage(b.out)
		if err != nil {
			return
		}
		if len(m.method) > 0 && len(m.id) > 0 {
			var result any
			if m.method == "workspace/configuration" {
				result = []any{map[string]any{}}
			}
			resp := marshal(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(m.id), "result": result})
			b.mu.Lock()
			_ = writeMessage(b.in, resp)
			b.mu.Unlock()
			continue
		}
		if len(m.id) > 0 && len(m.method) == 0 {
			var id int
			_ = json.Unmarshal(m.id, &id)
			b.mu.Lock()
			ch := b.pending[id]
			delete(b.pending, id)
			b.mu.Unlock()
			if ch != nil {
				ch <- m.raw
			}
		}
		// Notifications from the revision backend, including diagnostics, are dropped.
	}
}

func (b *backend) request(method string, params any) (json.RawMessage, error) {
	b.mu.Lock()
	b.next++
	id := b.next
	raw := marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	ch := make(chan json.RawMessage, 1)
	b.pending[id] = ch
	err := writeMessage(b.in, raw)
	b.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-time.After(120 * time.Second):
		return nil, fmt.Errorf("timeout: %s", method)
	}
}

func (b *backend) notify(method string, params any) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return writeMessage(b.in, marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params}))
}

func (b *backend) stop() {
	if b != nil && b.cmd != nil && b.cmd.Process != nil {
		_ = b.cmd.Process.Kill()
	}
}

type state struct {
	backend    string
	args       []string
	language   string
	rootURI    string
	initParams json.RawMessage
	mu         sync.Mutex
	rev        *backend
	clientMu   sync.Mutex
}

func (s *state) ensureRevision() *backend {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rev != nil {
		return s.rev
	}
	rev, err := startBackend(s.backend, s.args, true)
	if err != nil {
		return nil
	}
	root := s.rootURI
	if root == "" {
		root = "file:///tmp"
	}
	var initResp json.RawMessage
	if len(s.initParams) > 0 {
		initResp, err = rev.request("initialize", json.RawMessage(s.initParams))
	} else {
		initResp, err = rev.request("initialize", map[string]any{
			"processId": os.Getpid(),
			"rootUri":   root,
			"capabilities": map[string]any{
				"textDocument": map[string]any{"definition": map[string]any{"linkSupport": false}},
				"workspace":    map[string]any{"configuration": true, "workspaceFolders": true},
			},
			"workspaceFolders": []any{map[string]any{"uri": root, "name": "proxy"}},
		})
	}
	fmt.Fprintf(os.Stderr, "[proxy] revision init root=%s resp=%s err=%v\n", root, string(initResp), err)
	if err != nil {
		rev.stop()
		return nil
	}
	_ = rev.notify("initialized", map[string]any{})
	s.rev = rev
	return rev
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
	fmt.Fprintf(os.Stderr, "[proxy] revision uri=%s textlen=%d position=%s\n", p.TextDocument.URI, len(p.Text), string(p.Position))
	rev := s.ensureRevision()
	if rev == nil {
		s.respond(m.id, nil, "proxy: failed to start revision backend")
		return
	}
	uri := p.TextDocument.URI
	fmt.Fprintf(os.Stderr, "[proxy] didOpen uri=%s textlen=%d position=%s\n", uri, len(p.Text), string(p.Position))
	_ = rev.notify("textDocument/didOpen", map[string]any{
		"textDocument": map[string]any{"uri": uri, "languageId": s.language, "version": 1, "text": p.Text},
	})
	resp, err := rev.request("textDocument/definition", map[string]any{
		"textDocument": map[string]any{"uri": uri},
		"position":     p.Position,
	})
	fmt.Fprintf(os.Stderr, "[proxy] definition resp=%s err=%v\n", string(resp), err)
	if err != nil {
		s.respond(m.id, nil, err.Error())
		return
	}
	var parsed struct {
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	_ = json.Unmarshal(resp, &parsed)
	if len(parsed.Error) > 0 {
		s.respondRaw(m.id, nil, parsed.Error)
		return
	}
	s.respondRaw(m.id, parsed.Result, nil)
}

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
	_ = writeMessage(os.Stdout, marshal(obj))
	s.clientMu.Unlock()
}

func main() {
	backend := flag.String("backend", "", "path to the real language server")
	args := flag.String("args", "", "space-separated arguments for the backend")
	language := flag.String("language", "go", "languageId for the revision document")
	flag.Parse()
	if *backend == "" {
		fmt.Fprintln(os.Stderr, "usage: lsp-proxy -backend <command> [-args <args>] [-language <id>]")
		os.Exit(2)
	}
	backendArgs := []string{}
	if *args != "" {
		backendArgs = strings.Fields(*args)
	}
	primary, err := startBackend(*backend, backendArgs, false)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	s := &state{backend: *backend, args: backendArgs, language: *language}

	go func() {
		for {
			m, err := readMessage(primary.out)
			if err != nil {
				return
			}
			s.clientMu.Lock()
			_ = writeMessage(os.Stdout, m.raw)
			s.clientMu.Unlock()
		}
	}()

	r := bufio.NewReader(os.Stdin)
	for {
		m, err := readMessage(r)
		if err != nil {
			break
		}
		if m.method == "initialize" {
			var req struct {
				Params json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(m.raw, &req)
			s.initParams = req.Params
			var params struct {
				RootURI string `json:"rootUri"`
			}
			_ = json.Unmarshal(req.Params, &params)
			fmt.Fprintf(os.Stderr, "[proxy] initialize root=%s\n", params.RootURI)
			s.rootURI = params.RootURI
		}
		if m.method == "openidea/revisionDefinition" {
			go s.handleRevision(m)
			continue
		}
		primary.mu.Lock()
		err = writeMessage(primary.in, m.raw)
		primary.mu.Unlock()
		if err != nil {
			break
		}
	}
	primary.stop()
	s.mu.Lock()
	s.rev.stop()
	s.mu.Unlock()
}
