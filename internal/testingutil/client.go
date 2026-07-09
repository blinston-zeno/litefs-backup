package testingutil

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/stephen/litefs-backup/httputil"
	"github.com/superfly/ltx"
)

// Client implements the LiteFS Cloud HTTP API client.
type Client struct {
	baseURL url.URL

	// AuthToken, when set, is sent verbatim as the Authorization header,
	// overriding Cluster/Token below. Prefer Cluster (+ Token) for new
	// tests; this remains for tests exercising raw/malformed headers.
	AuthToken string
	Cluster   string
	// Token is an optional auth secret appended to the cluster header
	// (i.e. "cluster <Cluster> <Token>"), for exercising the shared-secret
	// auth layer (LFSB_AUTH_TOKEN). Leave empty to send the legacy 2-part
	// "cluster <Cluster>" header.
	Token      string
	ClusterID  string
	HTTPClient *http.Client
}

// NewClient returns a new instance of the client.
func NewClient(u url.URL) (*Client, error) {
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("invalid LiteFS Cloud URL scheme: %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("LiteFS Cloud URL host required")
	}

	return &Client{
		baseURL: url.URL{
			Scheme: u.Scheme,
			Host:   u.Host,
		},

		HTTPClient: http.DefaultClient,
	}, nil
}

// NewClientForCluster is a convenience for tests against lfsb-server: it builds a
// Client authenticated as the given cluster via the header
// Authorization: "cluster <cluster>".
func NewClientForCluster(tb testing.TB, baseURL url.URL, cluster string) *Client {
	tb.Helper()

	c, err := NewClient(baseURL)
	if err != nil {
		tb.Fatal(err)
	}
	c.AuthToken = "cluster " + cluster
	return c
}

// PosMap returns the replication position for all databases on the backup service.
func (c *Client) PosMap(ctx context.Context) (map[string]ltx.Pos, error) {
	req, err := c.newRequest(http.MethodGet, "/pos", nil, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	m := make(map[string]ltx.Pos)
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	return m, nil
}

// WriteTx writes an LTX file to the backup service. The file must be
// contiguous with the latest LTX file on the backup service or else it
// will return an ltx.PosMismatchError.
func (c *Client) WriteTx(ctx context.Context, name string, r io.Reader) error {
	resp, err := c.WriteTxRaw(ctx, name, r)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// WriteTxRaw is WriteTx but returns the *http.Response so callers can read
// response headers (e.g. Litefs-Hwm).
func (c *Client) WriteTxRaw(ctx context.Context, name string, r io.Reader) (*http.Response, error) {
	req, err := c.newRequest(http.MethodPost, "/db/tx", url.Values{
		"db": {name},
	}, r)
	if err != nil {
		return nil, err
	}

	return c.doRequest(ctx, req)
}

// Snapshot fetches a snapshot of the database in the given format ("", "ltx",
// or "sqlite"). The caller is responsible for closing (and typically reading)
// the response body.
func (c *Client) Snapshot(ctx context.Context, name, format string) (*http.Response, error) {
	q := url.Values{"db": {name}}
	if format != "" {
		q.Set("format", format)
	}

	req, err := c.newRequest(http.MethodGet, "/db/snapshot", q, nil)
	if err != nil {
		return nil, err
	}

	return c.doRequest(ctx, req)
}

// RestoreCheck calls GET /db/restore/check with the given query parameters
// (typically "txid" or "timestamp") and returns the certified restore point.
func (c *Client) RestoreCheck(ctx context.Context, name string, q url.Values) (txID ltx.TXID, ts time.Time, err error) {
	qq := url.Values{"db": {name}}
	for k := range q {
		qq.Set(k, q.Get(k))
	}

	req, err := c.newRequest(http.MethodGet, "/db/restore/check", qq, nil)
	if err != nil {
		return 0, time.Time{}, err
	}

	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return 0, time.Time{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Timestamp time.Time `json:"timestamp"`
		TXID      ltx.TXID  `json:"txID"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, time.Time{}, err
	}
	return body.TXID, body.Timestamp, nil
}

// Restore calls POST /db/restore with the given query parameters (typically
// "txid" or "timestamp") and returns the new TXID created by the restore.
func (c *Client) Restore(ctx context.Context, name string, q url.Values) (ltx.TXID, error) {
	txID, _, err := c.RestoreWithTimestamp(ctx, name, q)
	return txID, err
}

// RestoreWithTimestamp is Restore, but also returns the resolved restore
// target's timestamp (G-18) -- the point actually restored to, which for a
// timestamp restore may be coarser than the requested timestamp.
func (c *Client) RestoreWithTimestamp(ctx context.Context, name string, q url.Values) (ltx.TXID, time.Time, error) {
	qq := url.Values{"db": {name}}
	for k := range q {
		qq.Set(k, q.Get(k))
	}

	req, err := c.newRequest(http.MethodPost, "/db/restore", qq, nil)
	if err != nil {
		return 0, time.Time{}, err
	}

	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return 0, time.Time{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		TXID      ltx.TXID  `json:"txID"`
		Timestamp time.Time `json:"timestamp"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, time.Time{}, err
	}
	return body.TXID, body.Timestamp, nil
}

// Upload uploads a raw SQLite database to the backup service, returning the
// TXID of the resulting snapshot.
func (c *Client) Upload(ctx context.Context, name string, r io.Reader) (ltx.TXID, error) {
	req, err := c.newRequest(http.MethodPost, "/db/upload", url.Values{
		"db": {name},
	}, r)
	if err != nil {
		return 0, err
	}

	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		TXID ltx.TXID `json:"txID"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, err
	}
	return body.TXID, nil
}

// Info fetches GET /db/info. The caller is responsible for closing (and
// typically reading/decoding) the response body.
func (c *Client) Info(ctx context.Context, name string, all bool) (*http.Response, error) {
	q := url.Values{"db": {name}}
	if all {
		q.Set("all", "")
	}

	req, err := c.newRequest(http.MethodGet, "/db/info", q, nil)
	if err != nil {
		return nil, err
	}

	return c.doRequest(ctx, req)
}

// DeleteDB deletes a database via DELETE /db.
func (c *Client) DeleteDB(ctx context.Context, name string) error {
	req, err := c.newRequest(http.MethodDelete, "/db", url.Values{
		"db": {name},
	}, nil)
	if err != nil {
		return err
	}

	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// newRequest returns a new HTTP request with the given context & auth parameters.
func (c *Client) newRequest(method, path string, q url.Values, body io.Reader) (*http.Request, error) {
	qq := url.Values{}
	for k := range q {
		qq.Set(k, q.Get(k))
	}

	u := c.baseURL
	u.Path = path
	u.RawQuery = qq.Encode()

	req, err := http.NewRequest(method, u.String(), body)
	if err != nil {
		return nil, err
	}

	// Build the Authorization header. The server only ever reads this
	// header (a "?cluster=" query param, previously set above, was never
	// read by the server - defect N1). AuthToken, when set, is a raw
	// override for tests exercising malformed/legacy headers directly;
	// otherwise Cluster (+ optional Token, for the shared-secret auth
	// layer) builds the "cluster <name>[ <token>]" header.
	switch {
	case c.AuthToken != "":
		req.Header.Set("Authorization", c.AuthToken)
	case c.Cluster != "" && c.Token != "":
		req.Header.Set("Authorization", "cluster "+c.Cluster+" "+c.Token)
	case c.Cluster != "":
		req.Header.Set("Authorization", "cluster "+c.Cluster)
	}
	if c.ClusterID != "" {
		req.Header.Set("Litefs-Cluster-Id", c.ClusterID)
	}
	return req, nil
}

// doRequest executes the request and returns an error if the response is not a 2XX.
func (c *Client) doRequest(ctx context.Context, req *http.Request) (*http.Response, error) {
	resp, err := c.HTTPClient.Do(req.WithContext(ctx))
	if err != nil {
		return nil, err
	}

	// If this is not a 2XX code then read the body as an error message.
	if !isSuccessfulStatusCode(resp.StatusCode) {
		return nil, readResponseError(resp)
	}

	return resp, nil
}

// readResponseError reads the response body as an error message & closes the body.
func readResponseError(resp *http.Response) error {
	defer func() { _ = resp.Body.Close() }()

	// Read up to 64KB of data from the body for the error message.
	buf, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return err
	}

	// Attempt to decode as a JSON error.
	var e httputil.ErrorResponse
	if err := json.Unmarshal(buf, &e); err != nil {
		return fmt.Errorf("client error (%d): %s", resp.StatusCode, string(buf))
	}

	// Match specific types of errors.
	switch e.Code {
	case "EPOSMISMATCH":
		if e.Pos != nil {
			return ltx.NewPosMismatchError(*e.Pos)
		} else {
			return ltx.NewPosMismatchError(ltx.Pos{})
		}
	default:
		return lfsb.Errorf(httputil.HTTPCodeToErrorType(resp.StatusCode), e.Code, e.Error)
	}
}

func isSuccessfulStatusCode(code int) bool {
	return code >= 200 && code < 300
}
