package dontforget_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"encoding/json"
	"io"
	"sync"

	"github.com/deployagram/deployagram-go-dontforget-godog-proxy-sarama-demo/dontforget"
)

const topicBase = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"

const consumerGroup = "boot-dont-forget"

var sampleSuggestion = dontforget.SuggestionMessage{
	Email: "vitest@nodejs.com",
	Suggestion: dontforget.BookSuggestion{
		Name:    "Refactoring",
		Edition: "1st",
		Format:  "paperback",
		Authors: []string{"Fowler Martin", "Beck Kent"},
	},
}

var expectedEmail = dontforget.EmailRequest{
	Email:   "vitest@nodejs.com",
	Subject: "Don't forget to check this out!",
	Body:    "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!",
}

// emailerDouble is a stand-in for the Emailer. It answers POST /Emailer/email with 204 and keeps each email. It listens
// on the given address, so the Proxy can reach it through host.docker.internal when the address is 0.0.0.0.
type emailerDouble struct {
	server   *httptest.Server
	port     int
	mu       sync.Mutex
	received []dontforget.EmailRequest
}

func startEmailerDouble(listenAddr string) (*emailerDouble, error) {
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	double := &emailerDouble{port: listener.Addr().(*net.TCPAddr).Port}
	double.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var email dontforget.EmailRequest
		if err := json.Unmarshal(body, &email); err == nil && r.URL.Path == dontforget.EmailPath {
			double.mu.Lock()
			double.received = append(double.received, email)
			double.mu.Unlock()
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	double.server.Listener.Close()
	double.server.Listener = listener
	double.server.Start()
	return double, nil
}

// URL is the double's address on this machine.
func (d *emailerDouble) URL() string { return d.server.URL }

// Port is the double's port.
func (d *emailerDouble) Port() int { return d.port }

// reset forgets the emails received by earlier scenarios.
func (d *emailerDouble) reset() {
	d.mu.Lock()
	d.received = nil
	d.mu.Unlock()
}

// Received returns the emails received so far.
func (d *emailerDouble) Received() []dontforget.EmailRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]dontforget.EmailRequest(nil), d.received...)
}
