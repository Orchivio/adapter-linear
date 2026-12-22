//go:build conformance

// Package conformancefake stands in for the Linear GraphQL API with exactly what
// orchivio-conformance needs: one ticket, one status, one valid token and, on
// request, one comment. It is built only with -tags conformance.
package conformancefake

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/orchivio/adapter-linear/internal/linear"
)

const (
	Token         = "conformance-token"
	Ticket        = "ORC-1"
	Status        = "Done"
	Organization  = "conformance-org"
	WebhookSecret = "conformance-webhook-secret"
	// AppWebhookSecret is the app secret the adapter is configured with in the conformance build.
	AppWebhookSecret = "conformance-app-webhook-secret"
	team             = "ORC"
	commentID        = "conformance-comment"
)

// Fake is the running stand-in; URL is the GraphQL endpoint.
type Fake struct {
	*httptest.Server
	mu        sync.Mutex
	state     string
	commentAt time.Time // zero until the first comment read creates the one event
}

// Start serves the fake on a local port until Close.
func Start() *Fake {
	f := &Fake{state: "Todo"}
	f.Server = httptest.NewServer(http.HandlerFunc(f.graphql))
	return f
}

// Credential is the stored credential for Token.
func (f *Fake) Credential() []byte {
	data, _ := json.Marshal(linear.Credential{AccessToken: Token, OrganizationID: Organization})
	return data
}

// Webhook returns a comment webhook signed with WebhookSecret, stamped now:
// the adapter accepts it for webhookTolerance (60s).
func (f *Fake) Webhook() (secret string, body []byte, headers map[string]string) {
	body, headers = signedComment(WebhookSecret)
	return WebhookSecret, body, headers
}

// AppWebhook is the same webhook signed with AppWebhookSecret, for the app-wide way.
func (f *Fake) AppWebhook() (body []byte, headers map[string]string) {
	return signedComment(AppWebhookSecret)
}

func signedComment(secret string) (body []byte, headers map[string]string) {
	now := time.Now()
	body, _ = json.Marshal(map[string]any{"type": "Comment", "action": "create", "organizationId": Organization,
		"createdAt": now, "webhookTimestamp": now.UnixMilli(), "data": map[string]string{"id": commentID}})
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return body, map[string]string{"linear-signature": hex.EncodeToString(mac.Sum(nil))}
}

// comment is the one event. It is created at the first read, a second ahead,
// so it is newer than any cursor the adapter set before asking.
func (f *Fake) comment() map[string]any {
	if f.commentAt.IsZero() {
		f.commentAt = time.Now().Add(time.Second)
	}
	return map[string]any{"id": commentID, "body": "conformance comment", "createdAt": f.commentAt,
		"user":  map[string]string{"id": "conformance-human", "name": "Human", "displayName": "human"},
		"issue": map[string]any{"identifier": Ticket, "team": map[string]string{"key": team}}}
}

func nodes(items ...any) map[string]any {
	return map[string]any{"nodes": append([]any{}, items...), "pageInfo": map[string]any{"hasNextPage": false}}
}

// graphql answers the adapter's queries, told apart by their text.
func (f *Fake) graphql(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+Token {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var req struct {
		Query     string
		Variables map[string]any
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	known := req.Variables["ref"] == Ticket
	f.mu.Lock()
	defer f.mu.Unlock()
	var data map[string]any
	switch q := req.Query; {
	case strings.Contains(q, "viewer"):
		data = map[string]any{"viewer": map[string]string{"id": "conformance-bot", "name": "Orchivio", "displayName": "orchivio"}}
	case strings.Contains(q, "comments("):
		data = map[string]any{"comments": nodes(f.comment())}
	case strings.Contains(q, "issues("):
		data = map[string]any{"issues": nodes()}
	case strings.Contains(q, "comment(id"):
		data = map[string]any{"comment": nil}
		if req.Variables["id"] == commentID {
			data["comment"] = f.comment()
		}
	case strings.Contains(q, "state { name }"):
		data = map[string]any{"issue": nil}
		if known {
			data["issue"] = map[string]any{"id": "conformance-issue", "state": map[string]string{"name": f.state}, "team": map[string]string{"id": "conformance-team"}}
		}
	case strings.Contains(q, "workflowStates("):
		data = map[string]any{"workflowStates": nodes(map[string]string{"id": "Todo", "name": "Todo"}, map[string]string{"id": Status, "name": Status})}
	case strings.Contains(q, "issueUpdate("):
		f.state, _ = req.Variables["stateId"].(string)
		data = map[string]any{"issueUpdate": map[string]bool{"success": true}}
	case strings.Contains(q, "issue(id: $ref)"):
		data = map[string]any{"issue": nil}
		if known {
			data["issue"] = map[string]any{"id": "conformance-issue", "identifier": Ticket, "title": "Conformance ticket", "labels": nodes()}
		}
	default:
		data = map[string]any{"issue": nil} // e.g. AssignmentByID: nothing there
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}
