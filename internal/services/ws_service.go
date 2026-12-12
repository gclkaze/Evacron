package services

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gclkaze/evacron/internal/output"
	"github.com/gclkaze/evacron/pkg/models"
	"github.com/gclkaze/evacron/pkg/utils"
	"github.com/magiconair/properties"
)

type WSServer struct {
	httpServer *http.Server
	props      *properties.Properties
	logger     output.Printer
	sched      *JobSchedulerService

	ctx    context.Context
	runner models.EventListener

	// token is the local connect token (never logged). Empty = refuse all.
	token string

	listenMu  sync.Mutex
	listeners map[*websocket.Conn]map[string]func()
}

func NewWSServer(props *properties.Properties, verbose bool, sched *JobSchedulerService, runner models.EventListener, token string) *WSServer {
	return &WSServer{props: props, logger: output.NewConsolePrinter(verbose), sched: sched, runner: runner, token: token, listeners: make(map[*websocket.Conn]map[string]func())}
}

func (s *WSServer) prepare(ctx context.Context) (net.Listener, error) {
	if s.token == "" {
		return nil, errors.New("websocket token is empty; refusing to start without authentication")
	}
	addr, err := s.getWSServerAddr()
	if err != nil {
		return nil, err
	}
	s.ctx = ctx

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.handleWS)
	s.httpServer = &http.Server{Addr: addr, Handler: mux}

	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return nil, err
	}
	s.logger.Info("Starting Web Socket Server...listening at " + addr)
	return ln, nil
}

func (s *WSServer) Start(ctx context.Context) error {
	ln, err := s.prepare(ctx)
	if err != nil {
		return err
	}
	// Serve in the background; a failure is reported, never log.Fatal.
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error(fmt.Errorf("http server error: %w", err))
		}
	}()
	return nil
}

func (s *WSServer) StartBlocking(ctx context.Context) error {
	ln, err := s.prepare(ctx)
	if err != nil {
		return err
	}
	return s.httpServer.Serve(ln)
}

// getWSServerAddr returns the bind address. Only loopback is allowed: the
// host must be 127.0.0.1 or "localhost" (bound as 127.0.0.1); empty means
// 127.0.0.1. Anything else is refused.
func (s *WSServer) getWSServerAddr() (string, error) {
	if s.props == nil {
		return "", errors.New("websocket server properties are empty")
	}
	host := strings.TrimSpace(s.props.GetString("ws_server_host", ""))
	switch strings.ToLower(host) {
	case "", "localhost", "127.0.0.1":
		host = "127.0.0.1"
	default:
		return "", fmt.Errorf("ws_server_host %q refused: the WebSocket server binds 127.0.0.1 only", host)
	}
	port := s.props.GetInt("ws_server_port", 0)
	if port <= 0 || port > 65535 {
		return "", errors.New("ws_server_port value is empty, missing or out of range")
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func isLoopbackHost(hostport string) bool {
	h, _, err := net.SplitHostPort(hostport)
	if err != nil {
		h = hostport
	}
	return strings.EqualFold(h, "localhost") || h == "127.0.0.1"
}

// authorize checks a connect request before the upgrade. Rules:
//  1. Host must be loopback (blocks DNS rebinding).
//  2. ANY Origin header refuses the connection (browsers always send one;
//     native clients such as evamon send none).
//  3. "Authorization: Bearer <token>" must match the local token.
//
// It returns the HTTP status to answer with (0 = accepted).
func (s *WSServer) authorize(r *http.Request) (int, string) {
	if !isLoopbackHost(r.Host) {
		return http.StatusForbidden, "bad host"
	}
	if _, has := r.Header["Origin"]; has {
		return http.StatusForbidden, "origin not allowed"
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if s.token == "" || got == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
		return http.StatusUnauthorized, "unauthorized"
	}
	return 0, ""
}

func (s *WSServer) handleWS(w http.ResponseWriter, r *http.Request) {
	if code, why := s.authorize(r); code != 0 {
		log.Printf("ws connection refused: %s", why) // never the header values
		http.Error(w, why, code)
		return
	}
	conn, err := websocket.Accept(w, r, nil) // default Origin verification stays on
	if err != nil {
		log.Printf("ws accept error: %v", err)
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "bye")

	ctx := r.Context()

	for {
		// Read next message
		_, data, err := conn.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				log.Println("ws client closed connection")
			} else {
				log.Printf("ws read error: %v", err)
			}
			return
		}

		var msg models.WSMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			log.Printf("invalid json: %v", err)
			_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"error","message":"invalid json"}`))
			continue
		}

		// Dispatch message
		if err := s.handleMessage(ctx, conn, msg); err != nil {
			log.Printf("handle message error: %v", err)
		}
	}
}

func (s *WSServer) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

func (s *WSServer) Stop() error {
	if s.httpServer == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}

func (s *WSServer) handleMessage(ctx context.Context, conn *websocket.Conn, msg models.WSMessage) error {

	switch msg.Type {

	case "ping":
		return conn.Write(ctx, websocket.MessageText, []byte(`{"type":"pong"}`))
	case "job.add":
		var req models.Job
		if err := json.Unmarshal(msg.Data, &req); err != nil {
			return err
		}
		req.ID = utils.GetRandomString()
		err := s.sched.AddJob(req)
		if err != nil {
			return conn.Write(ctx, websocket.MessageText, []byte(`{"type":"ack","id":"0"}`))
		}
		err = s.sched.CommitJobs()
		if err != nil {
			return conn.Write(ctx, websocket.MessageText, []byte(`{"type":"ack","id":"0"}`))
		}

		//here we actuall add it
		return conn.Write(ctx, websocket.MessageText, []byte(`{"type":"ack","id":"`+req.ID+`"}`))
	case "job.exists":
		var jobID string
		if err := json.Unmarshal(msg.Data, &jobID); err != nil {
			return err
		}

		var theMessage models.WSMessage
		exists := s.sched.JobExists(jobID)
		b, err := json.Marshal(exists)
		theMessage.Type = "job.exists"
		theMessage.Data = b
		theMessage.ID = jobID
		if err != nil {
			theMessage.Error = err.Error()
		}

		conv, err := theMessage.ToBytes()
		if err != nil {
			s.logger.Error(err)
		}
		return conn.Write(ctx, websocket.MessageText, []byte(conv))
	case "job.unlisten":
		return s.handleJobUnlisten(ctx, conn, msg)
	case "job.listen":
		return s.handleJobListen(ctx, conn, msg)
	case "subscribe":
		var req struct {
			JobID string `json:"job_id"`
		}
		if err := json.Unmarshal(msg.Data, &req); err != nil {
			return err
		}
		//s.subscribe(conn, req.JobID)
		return nil

	case "cmd.run":
		// trigger job execution
		//s.runJob(msg.Data)
		return conn.Write(ctx, websocket.MessageText, []byte(`{"type":"ack","id":"`+msg.ID+`"}`))

	default:
		return conn.Write(ctx, websocket.MessageText,
			[]byte(`{"type":"error","message":"unknown message type"}`))
	}
}

func (s *WSServer) addListener(conn *websocket.Conn, jobID string, unsub func()) {
	s.listenMu.Lock()
	defer s.listenMu.Unlock()

	m, ok := s.listeners[conn]
	if !ok {
		m = make(map[string]func())
		s.listeners[conn] = m
	}

	// If already listening to this job, replace old subscription defensively
	if old, exists := m[jobID]; exists && old != nil {
		old()
	}
	m[jobID] = unsub
}

func (s *WSServer) removeListener(conn *websocket.Conn, jobID string) {
	s.listenMu.Lock()
	defer s.listenMu.Unlock()

	m, ok := s.listeners[conn]
	if !ok {
		return
	}

	if unsub, exists := m[jobID]; exists {
		delete(m, jobID)
		if unsub != nil {
			unsub()
		}
	}

	if len(m) == 0 {
		delete(s.listeners, conn)
	}
}

func (s *WSServer) isListening(conn *websocket.Conn, jobID string) bool {
	s.listenMu.Lock()
	defer s.listenMu.Unlock()

	m, ok := s.listeners[conn]
	if !ok {
		return false
	}
	_, exists := m[jobID]
	return exists
}

func (s *WSServer) cleanupConn(conn *websocket.Conn) {
	s.listenMu.Lock()
	m := s.listeners[conn]
	delete(s.listeners, conn)
	s.listenMu.Unlock()

	for _, unsub := range m {
		if unsub != nil {
			unsub()
		}
	}
}
func (s *WSServer) handleJobUnlisten(ctx context.Context, conn *websocket.Conn, msg models.WSMessage) error {
	var jobID string
	if err := json.Unmarshal(msg.Data, &jobID); err != nil {
		return err
	}

	s.removeListener(conn, jobID)

	data, _ := json.Marshal(true)
	resp := models.WSMessage{Type: "job.unlisten", ID: jobID, Data: data}
	b, _ := resp.ToBytes()
	return conn.Write(ctx, websocket.MessageText, b)
}

func (s *WSServer) handleJobListen(ctx context.Context, conn *websocket.Conn, msg models.WSMessage) error {
	var jobID string
	if err := json.Unmarshal(msg.Data, &jobID); err != nil {
		return err
	}

	// Exists?
	if !s.sched.JobExists(jobID) {
		data, _ := json.Marshal(false)

		resp := models.WSMessage{
			Type:  "job.listen",
			ID:    jobID,
			Data:  data,
			Error: "job not found",
		}
		b, err := resp.ToBytes()
		if err != nil {
			s.logger.Error(err)
			return err
		}
		return conn.Write(ctx, websocket.MessageText, b)
	}

	// Already listening? Return ack(true) and do nothing.
	if s.isListening(conn, jobID) {
		ackData, _ := json.Marshal(true)
		ack := models.WSMessage{Type: "job.listen", ID: jobID, Data: ackData}
		if b, err := ack.ToBytes(); err == nil {
			_ = conn.Write(ctx, websocket.MessageText, b)
		}
		return nil
	}

	// Subscribe to the job's event stream
	evCh, unsub := s.runner.Listen(jobID, 1024)

	// Register listener before starting goroutine (so concurrent unlisten can find it)
	s.addListener(conn, jobID, unsub)

	// Send ACK
	ackData, _ := json.Marshal(true)
	ack := models.WSMessage{Type: "job.listen", ID: jobID, Data: ackData}
	if b, err := ack.ToBytes(); err == nil {
		_ = conn.Write(ctx, websocket.MessageText, b)
	} else {
		s.logger.Error(err)
	}

	// Stream events
	go func() {
		// Ensure registry cleanup if goroutine exits on its own
		defer s.removeListener(conn, jobID)

		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-evCh:
				if !ok {
					return
				}

				evBytes, err := json.Marshal(e)
				if err != nil {
					s.logger.Error(err)
					continue
				}

				out := models.WSMessage{
					Type: "job.event",
					ID:   jobID,
					Data: evBytes,
				}

				b, err := out.ToBytes()
				if err != nil {
					s.logger.Error(err)
					continue
				}

				if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
					// likely disconnected
					return
				}
			}
		}
	}()

	return nil
}
