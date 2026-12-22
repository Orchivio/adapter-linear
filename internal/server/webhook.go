package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	pluginv1 "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/orchivio/adapter-linear/internal/linear"
	"github.com/orchivio/adapter-linear/internal/poller"
)

const (
	// webhookTolerance bounds the age of webhookTimestamp against replays.
	webhookTolerance = 60 * time.Second
	// webhookLookback is how far before the webhook's createdAt the issue history
	// counts; Linear stamps the history entry and the webhook a moment apart.
	webhookLookback = time.Minute
)

// validSignature checks sig, the hex HMAC-SHA256 of body under secret, in constant time.
func validSignature(secret, sig string, body []byte) bool {
	got, err := hex.DecodeString(sig)
	if secret == "" || err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

type webhookPayload struct {
	Type             string                     `json:"type"`
	Action           string                     `json:"action"`
	OrganizationID   string                     `json:"organizationId"`
	CreatedAt        time.Time                  `json:"createdAt"`
	WebhookTimestamp int64                      `json:"webhookTimestamp"` // unix ms
	UpdatedFrom      map[string]json.RawMessage `json:"updatedFrom"`
	Data             struct {
		ID string `json:"id"`
	} `json:"data"`
}

// HandleWebhook verifies a Linear webhook and turns it into the same events (and
// external ids) the poller emits. Three call shapes: per connection (request
// secret and credential), app-wide step 1 (neither: verified with the app secret,
// answers organizationId and NeedsCredential, no Linear call) and app-wide step 2
// (credential only: verified with the app secret, answers the events). The entity
// is re-read from Linear so filters and ids match polling; the orchestrator dedups.
// Events of teams the connection does not stream are returned too; the orchestrator
// routes by project key.
func (s *Server) HandleWebhook(ctx context.Context, req *pluginv1.HandleWebhookRequest) (*pluginv1.TrackerWebhookResponse, error) {
	secret := req.GetSecret()
	if secret == "" {
		secret = s.WebhookSecret
	}
	if secret == "" {
		return nil, status.Error(codes.FailedPrecondition, "no webhook secret configured")
	}
	if !validSignature(secret, req.GetHeaders()["linear-signature"], req.GetBody()) {
		return nil, status.Error(codes.Unauthenticated, "invalid webhook signature")
	}
	var p webhookPayload
	if err := json.Unmarshal(req.GetBody(), &p); err != nil {
		return nil, status.Error(codes.InvalidArgument, "webhook body is not JSON")
	}
	if age := s.oauth.Now().Sub(time.UnixMilli(p.WebhookTimestamp)); age > webhookTolerance || age < -webhookTolerance {
		return nil, status.Error(codes.Unauthenticated, "webhook timestamp outside tolerance")
	}
	if req.GetSecret() == "" && len(req.GetCredential().GetData()) == 0 {
		return &pluginv1.TrackerWebhookResponse{ExternalId: p.OrganizationID, NeedsCredential: true}, nil
	}
	cred, err := decode(req.GetCredential())
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.TrackerWebhookResponse{ExternalId: cred.OrganizationID}
	if p.OrganizationID != cred.OrganizationID {
		return resp, nil // signed for this connection, but about another workspace
	}
	ev, err := s.webhookEvent(ctx, s.oauth.Client(cred.AccessToken), p)
	if errors.Is(err, linear.ErrNotFound) {
		return resp, nil // deleted since: nothing to report
	}
	if err != nil {
		return nil, grpcError(err)
	}
	if ev != nil {
		resp.Events = []*pluginv1.TrackerEvent{ev}
	}
	return resp, nil
}

// webhookEvent returns nil for payloads polling would not turn into an event.
func (s *Server) webhookEvent(ctx context.Context, c *linear.Client, p webhookPayload) (*pluginv1.TrackerEvent, error) {
	switch {
	case p.Type == "Comment" && p.Action == "create":
	case p.Type == "Issue" && (p.Action == "create" || hasKey(p.UpdatedFrom, "assigneeId", "delegateId")):
	default:
		return nil, nil
	}
	viewer, err := c.Viewer(ctx)
	if err != nil {
		return nil, err
	}
	if p.Type == "Comment" {
		cm, err := c.CommentByID(ctx, p.Data.ID)
		if err != nil {
			return nil, err
		}
		return poller.CommentEvent(cm, viewer), nil
	}
	a, err := c.AssignmentByID(ctx, p.Data.ID)
	if err != nil {
		return nil, err
	}
	if ev := poller.AssignmentEvent(a, viewer, p.CreatedAt.Add(-webhookLookback)); ev != nil {
		return ev, nil
	}
	if wasViewer(p.UpdatedFrom, viewer.ID, "assigneeId", "delegateId") {
		return poller.UnassignWithoutHistory(a, viewer), nil
	}
	return nil, nil
}

// wasViewer reports that one of keys held the viewer's id before the update.
func wasViewer(from map[string]json.RawMessage, viewerID string, keys ...string) bool {
	for _, k := range keys {
		var id string
		if json.Unmarshal(from[k], &id) == nil && id == viewerID {
			return true
		}
	}
	return false
}

func hasKey(m map[string]json.RawMessage, keys ...string) bool {
	for _, k := range keys {
		if _, ok := m[k]; ok {
			return true
		}
	}
	return false
}
