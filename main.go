package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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
	supURI    string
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
	p := &primary{cmd: cmd, in: in, out: bufio.NewReader(out), pending: make(map[string]chan json.RawMessage), clientOut: clientOut, clientMu: clientMu}
	go p.readLoop()
	return p, nil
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
			p.supMu.Lock()
			sup := p.supURI
			p.supMu.Unlock()
			if sup != "" && params.TextDocument.URI == sup {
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

type state struct {
	p          *primary
	rootURI    string
	initParams json.RawMessage
	docMu      sync.Mutex
	docs       map[string]doc
	clientOut  io.Writer
	clientMu   *sync.Mutex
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
	s.docMu.Lock()
	delete(s.docs, req.Params.TextDocument.URI)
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

	s.docMu.Lock()
	d, ok := s.docs[uri]
	s.docMu.Unlock()
	if !ok {
		s.respond(m.id, nil, "proxy: document is not open")
		return
	}

	s.p.supMu.Lock()
	s.p.supURI = uri
	s.p.supMu.Unlock()
	go func(uri string) {
		time.Sleep(800 * time.Millisecond)
		s.p.supMu.Lock()
		if s.p.supURI == uri {
			s.p.supURI = ""
		}
		s.p.supMu.Unlock()
	}(uri)

	// Swap the primary server's document to HEAD with a full-text didChange.
	start := time.Now()
	logf("revision start uri=%s head_len=%d", uri, len(p.Text))
	_ = s.p.notify("textDocument/didChange", map[string]any{
		"textDocument":  map[string]any{"uri": uri, "version": d.version + 1},
		"contentChanges": []any{map[string]any{"text": p.Text}},
	})
	logf("HEAD didChange sent %.1fms", time.Since(start).Seconds()*1000)

	resp, err := s.p.request("textDocument/definition", map[string]any{
		"textDocument": map[string]any{"uri": uri},
		"position":     p.Position,
	})
	logf("definition returned %.1fms err=%v", time.Since(start).Seconds()*1000, err)

	// Restore the working copy.
	_ = s.p.notify("textDocument/didChange", map[string]any{
		"textDocument":  map[string]any{"uri": uri, "version": d.version + 2},
		"contentChanges": []any{map[string]any{"text": d.text}},
	})
	logf("restore sent %.1fms", time.Since(start).Seconds()*1000)
	s.docMu.Lock()
	s.docs[uri] = d
	s.docMu.Unlock()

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
	_ = writeMessage(s.clientOut, marshal(obj))
	s.clientMu.Unlock()
}

func main() {
	backend := flag.String("backend", "", "path to the real language server")
	args := flag.String("args", "", "space-separated arguments for the backend")
	flag.Parse()
	if *backend == "" {
		fmt.Fprintln(os.Stderr, "usage: lsp-proxy -backend <command> [-args <args>]")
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
	s := &state{p: p, docs: make(map[string]doc), clientOut: os.Stdout, clientMu: &clientMu}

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
		if err := p.sendRaw(m.raw); err != nil {
			break
		}
	}
	p.stop()
}
