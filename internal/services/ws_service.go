package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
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

	ctx context.Context
}

func NewWSServer(props *properties.Properties, verbose bool, sched *JobSchedulerService) *WSServer {
	return &WSServer{props: props, logger: output.NewConsolePrinter(verbose), sched: sched}
}

func (s *WSServer) Start(ctx context.Context) error {
	addr, err := s.getWSServerAddr()
	if err != nil {
		return err
	}

	s.ctx = ctx

	mux := http.NewServeMux()

	// Register the handler
	mux.HandleFunc("/ws", s.handleWS)

	s.httpServer = &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	s.logger.Info("Starting Web Socket Server...listening at " + addr)

	// Start listening (non-blocking)
	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil &&
			err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	return nil
}

func (s *WSServer) StartBlocking(ctx context.Context) error {
	addr, err := s.getWSServerAddr()
	if err != nil {
		return err
	}

	s.ctx = ctx

	mux := http.NewServeMux()

	// Register the handler
	mux.HandleFunc("/ws", s.handleWS)

	s.httpServer = &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	s.logger.Info("Starting Web Socket Server...listening at " + addr)

	return s.httpServer.ListenAndServe()
}

func (s WSServer) getWSServerAddr() (string, error) {
	if s.props == nil {
		return "", errors.New("websocket server properties are empty")
	}

	host := s.props.GetString("ws_server_host", "")
	if host == "" {
		return "", errors.New("web socket server host value is empty or missing")
	}
	port := s.props.GetInt("ws_server_port", 0)
	if port == 0 {
		return "", errors.New("ws_server_port value is empty or missing")
	}
	return fmt.Sprintf("%s:%d", host, port), nil
}

func (s *WSServer) handleWS(w http.ResponseWriter, r *http.Request) {
	// Optional: auth check BEFORE accepting websocket
	/*	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if token == "" || !s.isValidToken(token) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	*/
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true, // ok for localhost; remove for remote
	})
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

	return nil
}
