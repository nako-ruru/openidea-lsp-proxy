package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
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

// lspConn is one session's connection to the gopls daemon. Session A serves the
// editor and is forwarded verbatim; session B holds a revision's text.
type lspConn struct {
	conn    net.Conn
	wMu     sync.Mutex
	pendMu  sync.Mutex
	pending map[string]chan json.RawMessage
	next    int
}

func newLspConn(conn net.Conn) *lspConn {
	return &lspConn{conn: conn, pending: make(map[string]chan json.RawMessage)}
}

func (c *lspConn) write(raw []byte) error {
	c.wMu.Lock()
	defer c.wMu.Unlock()
	return writeMessage(c.conn, raw)
}

func (c *lspConn) notify(method string, params any) error {
	return c.write(marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params}))
}

func (c *lspConn) request(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	c.pendMu.Lock()
	c.next++
	id := fmt.Sprintf("proxy-%d", c.next)
	ch := make(chan json.RawMessage, 1)
	c.pending[id] = ch
	c.pendMu.Unlock()

	raw := marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err := c.write(raw); err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-time.After(timeout):
		return nil, fmt.Errorf("timeout: %s", method)
	}
}

// daemon starts `backend [args] serve -listen 127.0.0.1:port` and returns its
// address and process.
func daemon(backend string, args []string) (string, *exec.Cmd, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	cmdArgs := append(append([]string{}, args...), "serve", "-listen", fmt.Sprintf("127.0.0.1:%d", port), "-listen.timeout", "2m")
	cmd := exec.Command(backend, cmdArgs...)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			c.Close()
			return addr, cmd, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "", cmd, fmt.Errorf("daemon did not listen on %s", addr)
}

type revision struct {
	mu          sync.Mutex
	initialized bool
	initParams  json.RawMessage
	open        map[string]string // uri -> hash of the text session B holds
	versions    map[string]int
	cache       map[string]json.RawMessage
}

func (r *revision) ensureInit(b *lspConn) error {
	if r.initialized {
		return nil
	}
	if len(r.initParams) == 0 {
		return fmt.Errorf("proxy: no initialize params yet")
	}
	resp, err := b.request("initialize", json.RawMessage(r.initParams), 120*time.Second)
	if err != nil {
		return err
	}
	var parsed struct {
		Error json.RawMessage `json:"error"`
	}
	_ = json.Unmarshal(resp, &parsed)
	if len(parsed.Error) > 0 {
		return fmt.Errorf("revision initialize: %s", parsed.Error)
	}
	_ = b.notify("initialized", map[string]any{})
	r.initialized = true
	return nil
}

// openText makes session B hold `text` for `uri`, opening or changing it once.
func (r *revision) openText(b *lspConn, uri, text, language string) error {
	sum := sha256.Sum256([]byte(text))
	hash := hex.EncodeToString(sum[:])
	if r.open[uri] == hash {
		return nil
	}
	if _, ok := r.open[uri]; ok {
		r.versions[uri]++
		if err := b.notify("textDocument/didChange", map[string]any{
			"textDocument":   map[string]any{"uri": uri, "version": r.versions[uri]},
			"contentChanges": []any{map[string]any{"text": text}},
		}); err != nil {
			return err
		}
	} else {
		r.versions[uri] = 1
		if err := b.notify("textDocument/didOpen", map[string]any{
			"textDocument": map[string]any{"uri": uri, "languageId": language, "version": 1, "text": text},
		}); err != nil {
			return err
		}
	}
	r.open[uri] = hash
	return nil
}

type revisionParams struct {
	TextDocument struct {
		URI string `json:"uri"`
	} `json:"textDocument"`
	Position json.RawMessage `json:"position"`
	Text     string          `json:"text"`
}

// runPassthrough forwards the editor's LSP stream verbatim to one backend. The
// backend answers openidea/revisionDefinition itself (java-analyzer does).
func runPassthrough(backend string, args []string) {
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
	go func() {
		_, _ = io.Copy(in, os.Stdin)
		_ = in.Close()
	}()
	_, _ = io.Copy(os.Stdout, out)
	_ = cmd.Process.Kill()
}

func main() {
	backend := flag.String("backend", "", "path to the real language server")
	args := flag.String("args", "", "space-separated arguments for the backend")
	language := flag.String("language", "go", "languageId for revision documents")
	passthrough := flag.Bool("passthrough", false, "forward everything to one backend; the server answers the revision request itself")
	swap := flag.Bool("swap", false, "one backend; the proxy swaps its document for revision requests")
	flag.Parse()
	if *backend == "" {
		fmt.Fprintln(os.Stderr, "usage: lsp-proxy -backend <command> [-args <args>] [-language <id>] [-passthrough | -swap]")
		os.Exit(2)
	}
	backendArgs := []string{}
	if *args != "" {
		backendArgs = strings.Fields(*args)
	}

	if *passthrough {
		runPassthrough(*backend, backendArgs)
		return
	}
	if *swap {
		runSwap(*backend, backendArgs, *language)
		return
	}

	addr, cmd, err := daemon(*backend, backendArgs)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	go func() { _ = cmd.Wait(); os.Exit(0) }()

	connA, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	connB, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	a := newLspConn(connA)
	b := newLspConn(connB)
	rev := &revision{open: make(map[string]string), versions: make(map[string]int), cache: make(map[string]json.RawMessage)}

	// Session A: the editor's traffic, forwarded verbatim in both directions.
	go func() {
		r := bufio.NewReader(connA)
		for {
			m, err := readMessage(r)
			if err != nil {
				os.Exit(0)
			}
			clientOutMu.Lock()
			err = writeMessage(os.Stdout, m.raw)
			clientOutMu.Unlock()
			if err != nil {
				os.Exit(0)
			}
		}
	}()

	// Session B: revision analysis only. Its responses and requests are ours to
	// answer; its notifications (diagnostics, progress, logs) go nowhere.
	go func() {
		r := bufio.NewReader(connB)
		for {
			m, err := readMessage(r)
			if err != nil {
				return
			}
			if len(m.method) > 0 && len(m.id) > 0 {
				var params struct {
					Items []any `json:"items"`
				}
				_ = json.Unmarshal(m.raw, &params)
				result := []any{}
				for range params.Items {
					result = append(result, map[string]any{})
				}
				_ = b.write(marshal(map[string]any{"jsonrpc": "2.0", "id": m.id, "result": result}))
				continue
			}
			if len(m.method) == 0 && len(m.id) > 0 {
				var id string
				if json.Unmarshal(m.id, &id) == nil {
					b.pendMu.Lock()
					ch := b.pending[id]
					delete(b.pending, id)
					b.pendMu.Unlock()
					if ch != nil {
						ch <- m.raw
					}
				}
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
		case "initialize":
			var req struct {
				Params json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(m.raw, &req)
			rev.initParams = req.Params
		case "openidea/revisionPrepare":
			var req struct {
				Params revisionParams `json:"params"`
			}
			_ = json.Unmarshal(m.raw, &req)
			go func(id json.RawMessage, p revisionParams) {
				rev.mu.Lock()
				defer rev.mu.Unlock()
				start := time.Now()
				if err := rev.ensureInit(b); err == nil {
					if err := rev.openText(b, p.TextDocument.URI, p.Text, *language); err != nil {
						logf("prepare %s: %v", p.TextDocument.URI, err)
					}
				} else {
					logf("prepare init: %v", err)
				}
				logf("prepare %s %.0fms", p.TextDocument.URI, ms(start))
				reply(id, nil, "")
				// Warm the package's analysis in the background: the pane is open,
				// the first hover or click should not pay it. The revision mutex is
				// still held, so a click waits for this instead of analysing twice.
				t0 := time.Now()
				_, _ = b.request("textDocument/semanticTokens/full", map[string]any{
					"textDocument": map[string]any{"uri": p.TextDocument.URI},
				}, 120*time.Second)
				logf("prepared analysis %s %.0fms", p.TextDocument.URI, ms(t0))
			}(m.id, req.Params)
			continue
		case "openidea/revisionDefinition":
			var req struct {
				Params revisionParams `json:"params"`
			}
			if err := json.Unmarshal(m.raw, &req); err != nil {
				reply(m.id, nil, err.Error())
				continue
			}
			go func(id json.RawMessage, p revisionParams) {
				sum := sha256.Sum256([]byte(p.TextDocument.URI + "|" + string(p.Position) + "|" + p.Text))
				key := hex.EncodeToString(sum[:])

				rev.mu.Lock()
				defer rev.mu.Unlock()
				if cached, ok := rev.cache[key]; ok {
					replyRaw(id, cached, nil)
					return
				}
				start := time.Now()
				if err := rev.ensureInit(b); err != nil {
					logf("revision init: %v", err)
					reply(id, nil, err.Error())
					return
				}
				if err := rev.openText(b, p.TextDocument.URI, p.Text, *language); err != nil {
					logf("revision open: %v", err)
					reply(id, nil, err.Error())
					return
				}
				resp, err := requestDefinitionRetrying(b, p.TextDocument.URI, p.Position)
				if err != nil {
					logf("revision definition: %v", err)
					reply(id, nil, err.Error())
					return
				}
				var parsed struct {
					Result json.RawMessage `json:"result"`
					Error  json.RawMessage `json:"error"`
				}
				_ = json.Unmarshal(resp, &parsed)
				logf("revision %s %.0fms", p.TextDocument.URI, ms(start))
				if len(parsed.Error) > 0 {
					replyRaw(id, nil, parsed.Error)
					return
				}
				rev.cache[key] = parsed.Result
				replyRaw(id, parsed.Result, nil)
			}(m.id, req.Params)
			continue
		}
		if err := a.write(m.raw); err != nil {
			break
		}
	}
	_ = cmd.Process.Kill()
}

func ms(t time.Time) float64 { return time.Since(t).Seconds() * 1000 }

// requestDefinitionRetrying asks for the definition and, while the answer is
// empty, asks again: the server may still be loading the package when the first
// probe arrives, and an empty answer would be cached as "no target" by the
// editor until the diff is reopened.
func requestDefinitionRetrying(b *lspConn, uri string, position json.RawMessage) (json.RawMessage, error) {
	var last json.RawMessage
	for attempt := 0; attempt < 3; attempt++ {
		resp, err := b.request("textDocument/definition", map[string]any{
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
			return resp, nil
		}
		if attempt < 2 {
			time.Sleep(400 * time.Millisecond)
		}
	}
	return last, nil
}

var clientOutMu sync.Mutex

func reply(id json.RawMessage, result any, errText string) {
	if errText != "" {
		replyRaw(id, nil, marshal(map[string]any{"code": -32000, "message": errText}))
		return
	}
	replyRaw(id, marshal(result), nil)
}

func replyRaw(id json.RawMessage, result json.RawMessage, errRaw json.RawMessage) {
	obj := map[string]any{"jsonrpc": "2.0"}
	if len(id) > 0 {
		obj["id"] = json.RawMessage(id)
	}
	if len(errRaw) > 0 {
		obj["error"] = json.RawMessage(errRaw)
	} else {
		obj["result"] = json.RawMessage(result)
	}
	clientOutMu.Lock()
	_ = writeMessage(os.Stdout, marshal(obj))
	clientOutMu.Unlock()
}
