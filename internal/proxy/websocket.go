package proxy

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"buffr/internal/cassette"
)

// upgrader matches the typical browser/CLI defaults. CheckOrigin always
// returns true because buffr is a test proxy by design — it doesn't enforce
// cross-origin policies, it just relays whatever the client and server want
// to say to each other.
var upgrader = websocket.Upgrader{
	CheckOrigin:      func(r *http.Request) bool { return true },
	ReadBufferSize:   4096,
	WriteBufferSize:  4096,
	HandshakeTimeout: 30 * time.Second,
}

// EgressDialer dials upstream WebSocket connections in record/auto mode. It
// defaults to gorilla's DefaultDialer (system-root TLS verification). Exported
// so forward-proxy tests can trust a local wss test server; production should
// leave it at the default.
var EgressDialer = websocket.DefaultDialer

// AutoWSHandler replays the next recorded WebSocket session when one is
// available, and falls back to forwarding + recording when the cassette is
// exhausted. Matches the record-on-miss semantics of AutoHandler.
func AutoWSHandler(target *url.URL, rec *Recorder, rep *wsReplayer) http.Handler {
	record := RecordWSHandler(target, rec)
	replay := ReplayWSHandler(rep)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rep.HasForPath(matchHost(r), r.URL.Path) {
			replay.ServeHTTP(w, r)
			return
		}
		record.ServeHTTP(w, r)
	})
}

// RecordWSHandler proxies WebSocket connections to the upstream target and
// records every frame in both directions to the recorder.
//
// Headers from the client's upgrade request are forwarded to the upstream
// (minus hop-by-hop and the WebSocket-specific ones the dialer sets itself).
// On any error after the upgrade succeeds, the connection is closed and a
// partial recording is flushed so debugging is possible.
func RecordWSHandler(target *url.URL, rec *Recorder) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		clientConn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			// upgrader already responded with an error status
			return
		}
		defer clientConn.Close()

		upstreamURL := *target
		upstreamURL.Scheme = wsScheme(upstreamURL.Scheme)
		upstreamURL.Path = singleJoin(upstreamURL.Path, r.URL.Path)
		upstreamURL.RawQuery = r.URL.RawQuery

		upstreamHeader := http.Header{}
		copyUpgradeHeaders(upstreamHeader, r.Header)

		upConn, upResp, err := EgressDialer.Dial(upstreamURL.String(), upstreamHeader)
		if err != nil {
			slog.Error("WS "+r.URL.Path, "err", err, "src", "upstream")
			if upResp != nil {
				upResp.Body.Close()
			}
			_ = clientConn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseProtocolError, "buffr: upstream dial failed"),
				time.Now().Add(time.Second),
			)
			return
		}
		defer upConn.Close()

		session := &cassette.WSSession{
			Request: cassette.WSRequest{
				Path:    r.URL.Path,
				Host:    matchHost(r),
				Query:   r.URL.RawQuery,
				Headers: filterRequestHeaders(r.Header),
			},
		}
		var (
			mu      sync.Mutex
			lastTS  = time.Now()
			closeCh = make(chan struct{})
			once    sync.Once
			pumps   sync.WaitGroup
		)
		pumps.Add(2)
		appendFrame := func(direction string, msgType int, payload []byte, closeCode int) {
			mu.Lock()
			defer mu.Unlock()
			now := time.Now()
			frame := cassette.WSFrame{
				Direction: direction,
				Opcode:    opcodeFromMessageType(msgType),
				DelayMs:   int(now.Sub(lastTS) / time.Millisecond),
				CloseCode: closeCode,
			}
			if msgType == websocket.BinaryMessage {
				frame.DataB64 = base64.StdEncoding.EncodeToString(payload)
			} else {
				frame.Data = string(payload)
			}
			session.Frames = append(session.Frames, frame)
			lastTS = now
		}
		closeOnce := func() { once.Do(func() { close(closeCh) }) }

		// Client → Upstream pump
		go func() {
			defer pumps.Done()
			defer closeOnce()
			for {
				msgType, payload, err := clientConn.ReadMessage()
				if err != nil {
					closeCode := closeErrorCode(err)
					appendFrame(cassette.DirClientToServer, websocket.CloseMessage, nil, closeCode)
					_ = upConn.WriteMessage(websocket.CloseMessage,
						websocket.FormatCloseMessage(closeCode, ""))
					return
				}
				appendFrame(cassette.DirClientToServer, msgType, payload, 0)
				if err := upConn.WriteMessage(msgType, payload); err != nil {
					return
				}
			}
		}()

		// Upstream → Client pump (this goroutine "owns" the function lifetime
		// so we can wait synchronously for either side to terminate).
		go func() {
			defer pumps.Done()
			defer closeOnce()
			for {
				msgType, payload, err := upConn.ReadMessage()
				if err != nil {
					closeCode := closeErrorCode(err)
					appendFrame(cassette.DirServerToClient, websocket.CloseMessage, nil, closeCode)
					_ = clientConn.WriteMessage(websocket.CloseMessage,
						websocket.FormatCloseMessage(closeCode, ""))
					return
				}
				appendFrame(cassette.DirServerToClient, msgType, payload, 0)
				if err := clientConn.WriteMessage(msgType, payload); err != nil {
					return
				}
			}
		}()

		<-closeCh
		// One pump has stopped; the other may still be blocked on ReadMessage.
		// Close both conns so it returns promptly, then wait for both to finish
		// before touching session.Frames — otherwise the still-running pump would
		// append frames while rec.Append marshals the session (a data race).
		_ = clientConn.Close()
		_ = upConn.Close()
		pumps.Wait()

		if err := rec.Append(cassette.Interaction{Type: "websocket", WebSocket: session}); err != nil {
			slog.Warn("WS cassette write failed", "path", r.URL.Path, "err", err)
		}
		slog.Info("WS "+r.URL.Path,
			"frames", len(session.Frames),
			"dur", fmtDur(time.Since(start)),
			"src", "upstream")
	})
}

// ReplayWSHandler serves a WebSocket session from the cassette, matched by
// host+path, then query, then leading client frames; recorded order only breaks
// ties between candidates that are indistinguishable by all three.
//
// Strict mode: every client-to-server frame must match the recorded frame
// at the corresponding position. On drift, the proxy closes the connection
// with a 1011 (internal error) so the test fails loudly rather than silently
// diverging from the recording.
type wsReplayer struct {
	mu       sync.Mutex
	sessions []*cassette.WSSession
	cursor   map[string]int // live host\x00path -> next index within its candidate set
}

// WSReplayer serves recorded WebSocket sessions; see NewWSReplayer.
type WSReplayer = wsReplayer

// NewWSReplayer takes ownership of every WebSocket session in the cassette.
func NewWSReplayer(c *cassette.Cassette) *wsReplayer {
	r := &wsReplayer{cursor: map[string]int{}}
	for _, it := range c.Interactions {
		if it.Type == "websocket" && it.WebSocket != nil {
			r.sessions = append(r.sessions, it.WebSocket)
		}
	}
	return r
}

// Remaining reports the number of recorded WS sessions. Replay is cyclic and
// never removes sessions (so a workload can be replayed repeatedly), hence this
// is the total session count, not a count-down.
func (r *wsReplayer) Remaining() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sessions)
}

// HasForPath reports whether takeForPath would return a session for host/path
// (without advancing the cursor). Used by the auto handler to decide replay vs
// record.
func (r *wsReplayer) HasForPath(host, path string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.candidatesForPath(host, path)) > 0
}

// candidatesForPath returns the recorded sessions servable for host/path, in
// recorded order. Sessions are matched by request path first; when no session
// was recorded for that exact path, path-less recorded sessions match as a
// back-compat fallback. Matching by path — not by global order — is what lets
// concurrent connections to different endpoints (e.g. /v1/realtime and
// /v1/audio/diarize during audio processing) each get their own recording
// instead of deadlocking on a swapped session.
//
// host narrows matching in forward-proxy mode where one cassette may hold
// sessions for several destinations. A non-empty live host only matches a
// recorded session whose host is the same or empty (legacy/reverse recordings),
// so reverse-mode behavior (host == "") is unchanged. Caller must hold r.mu.
func (r *wsReplayer) candidatesForPath(host, path string) []*cassette.WSSession {
	var exact, fallback []*cassette.WSSession
	for _, s := range r.sessions {
		if host != "" && s.Request.Host != "" && s.Request.Host != host {
			continue
		}
		switch {
		case s.Request.Path == path:
			exact = append(exact, s)
		case s.Request.Path == "":
			fallback = append(fallback, s)
		}
	}
	if len(exact) > 0 {
		return exact
	}
	return fallback
}

// takeForPath returns the sessions servable for host/path in the order the
// connection should prefer them, advancing a per-key cursor that rotates the
// list. Within one run, repeated connections to a path with N recorded sessions
// walk them in recorded order; the cursor wraps rather than exhausting, so the
// same WS workload replayed again against the same running buffr starts a fresh
// cycle and matches identically — idempotent across runs, the same property the
// HTTP matcher has.
//
// Tie-breaker: a WebSocket handshake carries no request body, so when a path
// has more than one recorded session the query string is the closest analogue
// of HTTP's body-aware match key for telling otherwise-identical paths apart
// (e.g. wss://…/v1/realtime?model=A vs ?model=B). When the live query uniquely
// narrows the path's sessions, that subset is served; when it matches none
// (e.g. it carries per-run noise), matching falls back to path-only cycling so
// it is never stricter than before. Anything still ambiguous after that is left
// to the caller to narrow by leading client frames (see narrowByClientFrames),
// with this rotation as the final tie-break among content-equal candidates.
func (r *wsReplayer) takeForPath(host, path, query string) []*cassette.WSSession {
	r.mu.Lock()
	defer r.mu.Unlock()
	pathCands := r.candidatesForPath(host, path)
	if len(pathCands) == 0 {
		return nil
	}
	cands, key := pathCands, host+"\x00"+path
	if len(pathCands) > 1 {
		if q := filterByQuery(pathCands, query); len(q) > 0 {
			cands, key = q, host+"\x00"+path+"\x00"+query
		}
	}
	offset := r.cursor[key] % len(cands)
	r.cursor[key]++
	rotated := make([]*cassette.WSSession, 0, len(cands))
	rotated = append(rotated, cands[offset:]...)
	return append(rotated, cands[:offset]...)
}

// filterByQuery returns the sessions whose recorded handshake query equals the
// live one, in recorded order. An empty result means the live query matched no
// recorded session and the caller should fall back to path-only matching.
//
// TODO(#1): the query is compared exactly, not run through IgnoreRule like HTTP
// bodies/paths. Fine while realtime handshakes carry only a stable ?model=…, but
// per-run noise (workspace_id, session token, timestamp) would break it. Extend
// IgnoreRule.In to accept request.query and normalize here before comparing.
func filterByQuery(sessions []*cassette.WSSession, query string) []*cassette.WSSession {
	var out []*cassette.WSSession
	for _, s := range sessions {
		if s.Request.Query == query {
			out = append(out, s)
		}
	}
	return out
}

// narrowByClientFrames picks one session out of several that path+query could
// not tell apart, by reading the connection's leading client frames: while the
// next expected frame is client_to_server in *every* remaining candidate, read
// it and keep only the candidates it matches; as soon as one candidate is due a
// server frame (or only one candidate is left) commit to the first survivor.
// Reading is safe exactly under that condition — the recordings themselves say
// the client speaks next, so no session that opens with a server frame (OpenAI
// realtime greets with session.created) is ever waited on.
//
// Returns the chosen session and how many of its frames the narrowing already
// consumed. A zero survivor count means the client's frames match no recording:
// genuine drift, reported against the first candidate for a useful diff.
func narrowByClientFrames(conn *websocket.Conn, cands []*cassette.WSSession) (*cassette.WSSession, int, error) {
	cursor := 0
	for len(cands) > 1 {
		for _, s := range cands {
			if cursor >= len(s.Frames) || s.Frames[cursor].Direction != cassette.DirClientToServer {
				return cands[0], cursor, nil
			}
		}
		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			return cands[0], cursor, nil // let the replay loop report the early close
		}
		var kept []*cassette.WSSession
		for _, s := range cands {
			if validateFrame(s.Frames[cursor], msgType, payload) == nil {
				kept = append(kept, s)
			}
		}
		if len(kept) == 0 {
			return cands[0], cursor, validateFrame(cands[0].Frames[cursor], msgType, payload)
		}
		cands, cursor = kept, cursor+1
	}
	return cands[0], cursor, nil
}

// ReplayWSHandler returns a Handler that serves the next recorded session per
// WebSocket connection. If the cassette has no more WS sessions, the upgrade
// is rejected with a 599 — same convention as the HTTP replay miss.
func ReplayWSHandler(rep *wsReplayer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		cands := rep.takeForPath(matchHost(r), r.URL.Path, r.URL.RawQuery)
		if len(cands) == 0 {
			slog.Warn("WS "+r.URL.Path, "src", "miss")
			http.Error(w, "buffr: no cassette ws session for "+r.URL.Path, 599)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		session, cursor, err := narrowByClientFrames(conn, cands)
		if err != nil {
			slog.Warn("WS cassette drift", "path", r.URL.Path, "frame", cursor, "err", err)
			_ = conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(1011, "buffr: cassette drift"),
				time.Now().Add(time.Second),
			)
			return
		}

		// Two passes over the frames in order: server-to-client are written
		// to the client (honoring delay), client-to-server are read and
		// validated. When the next recorded frame is c→s, block on reading
		// until the client sends; when it's s→c, sleep + write.
		slog.Info("WS "+r.URL.Path,
			"frames", len(session.Frames),
			"dur", fmtDur(time.Since(start)),
			"src", "cassette")
		for cursor < len(session.Frames) {
			f := session.Frames[cursor]
			switch f.Direction {
			case cassette.DirServerToClient:
				if f.DelayMs > 0 && !ReplayNoDelay {
					time.Sleep(time.Duration(f.DelayMs) * time.Millisecond)
				}
				msgType, payload, err := frameToMessage(f)
				if err != nil {
					return
				}
				if err := conn.WriteMessage(msgType, payload); err != nil {
					return
				}
				cursor++
			case cassette.DirClientToServer:
				msgType, payload, err := conn.ReadMessage()
				if err != nil {
					// Client closed early — only acceptable if the recorded
					// frame is also a close. Otherwise emit a clear error
					// before returning so the test sees what diverged.
					if f.Opcode != cassette.OpClose {
						slog.Warn("WS cassette drift: client closed early",
							"path", r.URL.Path, "frame", cursor, "opcode", f.Opcode, "err", err)
					}
					return
				}
				if err := validateFrame(f, msgType, payload); err != nil {
					slog.Warn("WS cassette drift", "path", r.URL.Path, "frame", cursor, "err", err)
					_ = conn.WriteControl(
						websocket.CloseMessage,
						websocket.FormatCloseMessage(1011, "buffr: cassette drift"),
						time.Now().Add(time.Second),
					)
					return
				}
				cursor++
			default:
				return
			}
		}
	})
}

func frameToMessage(f cassette.WSFrame) (int, []byte, error) {
	switch f.Opcode {
	case cassette.OpText:
		return websocket.TextMessage, []byte(f.Data), nil
	case cassette.OpBinary:
		if f.DataB64 != "" {
			data, err := base64.StdEncoding.DecodeString(f.DataB64)
			if err != nil {
				return 0, nil, err
			}
			return websocket.BinaryMessage, data, nil
		}
		return websocket.BinaryMessage, []byte(f.Data), nil
	case cassette.OpClose:
		return websocket.CloseMessage, websocket.FormatCloseMessage(f.CloseCode, ""), nil
	}
	return 0, nil, fmt.Errorf("unknown opcode %q", f.Opcode)
}

func validateFrame(expected cassette.WSFrame, gotType int, gotData []byte) error {
	wantOp := expected.Opcode
	gotOp := opcodeFromMessageType(gotType)
	if wantOp != gotOp {
		return fmt.Errorf("opcode mismatch: recorded=%s got=%s", wantOp, gotOp)
	}
	switch wantOp {
	case cassette.OpText:
		if expected.Data != string(gotData) {
			return fmt.Errorf("text payload mismatch:\nrecorded: %q\ngot:      %q", expected.Data, string(gotData))
		}
	case cassette.OpBinary:
		var wantBin []byte
		if expected.DataB64 != "" {
			b, err := base64.StdEncoding.DecodeString(expected.DataB64)
			if err != nil {
				return err
			}
			wantBin = b
		} else {
			wantBin = []byte(expected.Data)
		}
		if string(wantBin) != string(gotData) {
			return fmt.Errorf("binary payload mismatch (lengths: recorded=%d got=%d)", len(wantBin), len(gotData))
		}
	case cassette.OpClose:
		// Treat any close as matching a close in the cassette — clients send
		// many subtly-different close frames and exact-match would be noise.
	}
	return nil
}

func opcodeFromMessageType(t int) string {
	switch t {
	case websocket.TextMessage:
		return cassette.OpText
	case websocket.BinaryMessage:
		return cassette.OpBinary
	case websocket.CloseMessage:
		return cassette.OpClose
	}
	return "unknown"
}

func closeErrorCode(err error) int {
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		return ce.Code
	}
	return websocket.CloseAbnormalClosure
}

func wsScheme(s string) string {
	switch strings.ToLower(s) {
	case "http":
		return "ws"
	case "https":
		return "wss"
	}
	return s
}

// copyUpgradeHeaders forwards the client's headers to the upstream dial,
// minus the headers gorilla/websocket sets itself (it manages them through
// the dialer config). Connection/Upgrade-related headers would conflict.
var wsManagedHeaders = map[string]struct{}{
	"Upgrade":                  {},
	"Connection":               {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Extensions": {},
	"Host":                     {},
}

func copyUpgradeHeaders(dst, src http.Header) {
	for k, vs := range src {
		if _, skip := wsManagedHeaders[http.CanonicalHeaderKey(k)]; skip {
			continue
		}
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
}
