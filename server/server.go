package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/go-chi/chi/v5"
	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/stephen/litefs-backup/store"
	"github.com/stephen/litefs-backup/store/s3"
	"golang.org/x/sync/errgroup"
)

func Run(ctx context.Context, config *lfsb.Config) (*Server, error) {
	storageClient := s3.NewStorageClient(config)
	if err := storageClient.Open(ctx); err != nil {
		return nil, err
	}

	store := store.NewStore(config)
	store.RemoteClient = storageClient
	if err := store.Open(ctx); err != nil {
		return nil, err
	}

	s := NewServer(config, store)
	if err := s.Open(); err != nil {
		return nil, err
	}
	return s, nil
}

type Server struct {
	config *lfsb.Config
	store  *store.Store

	group  errgroup.Group
	server *http.Server
	ln     net.Listener
}

func NewServer(config *lfsb.Config, store *store.Store) *Server {
	return &Server{
		config: config,
		store:  store,
	}
}

func (s *Server) Open() error {
	r := chi.NewRouter()
	r.Use(httputil.CheckClusterAuth(s.config.AuthTokens))

	// By default chi's NotFound/MethodNotAllowed handlers write a plain-text
	// body, which breaks the {code,error} JSON contract every other
	// response follows: the CLI/client's decodeResponseError json-decodes
	// the body and, on failure, surfaces a misleading "internal error:
	// code=404" instead of a real error code (G-15). Emit the same JSON
	// shape as every other error (via httputil.WriteJSONError rather than
	// httputil.Error, since 404/405 don't correspond to any lfsb.ErrorType).
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		httputil.WriteJSONError(w, http.StatusNotFound, "ENOTFOUND", "no such route")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		httputil.WriteJSONError(w, http.StatusMethodNotAllowed, "EMETHODNOTALLOWED", "method not allowed")
	})

	if len(s.config.AuthTokens) > 0 {
		slog.Info("authentication enabled", slog.Int("tokens", len(s.config.AuthTokens)))
	} else {
		slog.Warn("authentication DISABLED — every request that names a cluster has full read/write/delete access; bind only to a private network interface (LFSB_BIND) or set LFSB_AUTH_TOKEN")
	}

	r.Route("/db", func(r chi.Router) {
		r.Get("/snapshot", httputil.APIHandler(s.handleGetDBSnapshot))
		r.Post("/tx", httputil.APIHandler(s.handlePostDBTx))
		r.Post("/restore", httputil.APIHandler(s.handlePostRestore))
		r.Get("/restore/check", httputil.APIHandler(s.handleGetRestoreCheck))
		r.Post("/upload", httputil.APIHandler(s.handlePostUpload))
		r.Get("/info", httputil.APIHandler(s.handleGetDBInfo))
		r.Delete("/", httputil.APIHandler(s.handleDeleteDB))
	})

	r.Get("/pos", httputil.APIHandler(s.handleGetPos))
	r.Get("/hwm", httputil.APIHandler(s.handleGetHWM))

	s.server = &http.Server{
		Handler: r,
		Addr:    s.config.Address,

		// ReadHeaderTimeout bounds how long a client may take to send the
		// request line + headers. This is the standard Slowloris defense: a
		// client that trickles headers a byte at a time would otherwise pin
		// a connection (and its goroutine) open indefinitely. IdleTimeout
		// bounds how long a keep-alive connection may sit idle between
		// requests, so a client that opens many connections and never sends
		// another request can't accumulate them forever.
		//
		// Deliberately NOT setting ReadTimeout or WriteTimeout: both bound
		// the entire request/response lifecycle, including body streaming,
		// and this server both accepts large database uploads (POST /db/tx,
		// POST /db/upload) and serves large snapshot downloads (GET
		// /db/snapshot) that can legitimately take longer than any fixed
		// timeout to transfer - a multi-GB restore shouldn't be truncated
		// mid-stream just because it's slow. ReadHeaderTimeout alone is
		// sufficient to close off the Slowloris attack surface without
		// bounding legitimate large transfers.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ln, err := net.Listen("tcp", s.config.Address)
	if err != nil {
		return err
	}
	s.ln = ln
	slog.Info("server listening", slog.String("addr", s.ln.Addr().String()))

	s.group.Go(func() error {
		defer sentry.Recover()
		if err := s.server.Serve(s.ln); err != nil && err != http.ErrServerClosed {
			return err
		}
		return nil
	})
	return nil
}

// Addr returns the bound listener address (e.g. "127.0.0.1:54321").
// Only valid after a successful call to Open().
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

func (s *Server) Close() error {
	if s.server != nil {
		if err := s.server.Close(); err != nil {
			return err
		}
	}

	err := s.group.Wait()

	if s.store != nil {
		if cerr := s.store.Close(); err == nil {
			err = cerr
		}
	}

	return err
}
