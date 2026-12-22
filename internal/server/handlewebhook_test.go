package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/orchivio/adapter-linear/internal/poller"
)

var hookNow = time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)

// hookIssue is delegated to the bot at hookNow-1s; hookComment mentions it.
var (
	hookIssue = `{"id":"i1","identifier":"ORC-1","createdAt":"2026-01-01T00:00:00Z","updatedAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","team":{"key":"ORC"},"delegate":{"id":"bot"},"history":{"nodes":[{"createdAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","actor":{"id":"pm","email":"pm@x","name":"PM"},"toDelegate":{"id":"bot"}}]}}`
	hookComment = `{"id":"c1","body":"@orchivio go","createdAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","user":{"id":"u1","email":"u@x","name":"U","displayName":"u"},"issue":{"identifier":"ORC-1","team":{"key":"ORC"}}}`
)

// hookServer fakes Linear GraphQL for both the poller and webhook lookups.
func hookServer(t *testing.T) *Server {
	lin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Query string }
		json.NewDecoder(r.Body).Decode(&req)
		switch {
		case strings.Contains(req.Query, "viewer"):
			w.Write([]byte(`{"data":{"viewer":{"id":"bot","displayName":"orchivio"}}}`))
		case strings.Contains(req.Query, "issues("):
			w.Write([]byte(`{"data":{"issues":{"nodes":[` + hookIssue + `],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(req.Query, "comments("):
			w.Write([]byte(`{"data":{"comments":{"nodes":[` + hookComment + `],"pageInfo":{"hasNextPage":false}}}}`))
		case strings.Contains(req.Query, "issue("):
			w.Write([]byte(`{"data":{"issue":` + hookIssue + `}}`))
		case strings.Contains(req.Query, "comment("):
			w.Write([]byte(`{"data":{"comment":` + hookComment + `}}`))
		default:
			http.Error(w, "unexpected", http.StatusInternalServerError)
		}
	}))
	t.Cleanup(lin.Close)
	srv := newServer(lin.URL, func() time.Time { return hookNow })
	t.Cleanup(srv.Close)
	return srv
}

func hookBody(typ, action string, at time.Time, updatedFrom string) string {
	return `{"type":"` + typ + `","action":"` + action + `","organizationId":"org-1","createdAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","webhookTimestamp":` + strconv.FormatInt(at.UnixMilli(), 10) + `,"data":{"id":"x"},"updatedFrom":` + updatedFrom + `}`
}

func hookRequest(secret, sig, body string) *pluginv1.HandleWebhookRequest {
	return &pluginv1.HandleWebhookRequest{Credential: cred("at-1", "org-1"), Secret: secret, Body: []byte(body), Headers: map[string]string{"linear-signature": sig}}
}

func TestLinearWebhookSignature(t *testing.T) {
	srv := hookServer(t)
	valid := hookBody("Comment", "create", hookNow.Add(-30*time.Second), `{}`)
	resp, err := srv.HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", valid), valid))
	if err != nil || len(resp.GetEvents()) != 1 || resp.GetExternalId() != "org-1" {
		t.Fatalf("valid: resp=%v err=%v", resp, err)
	}
	stale := hookBody("Comment", "create", hookNow.Add(-61*time.Second), `{}`)
	future := hookBody("Comment", "create", hookNow.Add(61*time.Second), `{}`)
	cases := map[string]*pluginv1.HandleWebhookRequest{
		"wrong secret": hookRequest("whsec", sign("other", valid), valid),
		"not hex":      hookRequest("whsec", "zz", valid),
		"stale":        hookRequest("whsec", sign("whsec", stale), stale),
		"future":       hookRequest("whsec", sign("whsec", future), future),
	}
	for name, req := range cases {
		_, err := srv.HandleWebhook(context.Background(), req)
		if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), "whsec") {
			t.Errorf("%s: err=%v", name, err)
		}
	}
}

func TestLinearWebhookSameExternalIDAsPoll(t *testing.T) {
	srv := hookServer(t)
	p := poller.New(func() time.Time { return hookNow.Add(-time.Minute) }, time.Hour)
	polled, err := p.Poll(context.Background(), srv.oauth.Client("at-1"), "org-1", []string{"ORC"})
	if err != nil || len(polled) != 2 {
		t.Fatalf("poll=%v err=%v", polled, err)
	}
	var hooked []*pluginv1.TrackerEvent
	for _, body := range []string{
		hookBody("Issue", "update", hookNow, `{"delegateId":null}`),
		hookBody("Comment", "create", hookNow, `{}`),
	} {
		resp, err := srv.HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))
		if err != nil {
			t.Fatal(err)
		}
		hooked = append(hooked, resp.GetEvents()...)
	}
	if len(hooked) != 2 || hooked[0].ExternalId != polled[0].ExternalId || hooked[1].ExternalId != polled[1].ExternalId ||
		hooked[0].Kind != pluginv1.TrackerEvent_ASSIGNED || !hooked[1].MentionsBot {
		t.Fatalf("hooked=%v polled=%v", hooked, polled)
	}
}

// hookFake serves a fixed issue/comment lookup; status 0 answers the payload.
func hookFake(t *testing.T, issue string, lookupStatus int) *Server {
	lin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Query string }
		json.NewDecoder(r.Body).Decode(&req)
		switch {
		case strings.Contains(req.Query, "viewer"):
			w.Write([]byte(`{"data":{"viewer":{"id":"bot","displayName":"orchivio"}}}`))
		case lookupStatus == http.StatusNotFound && strings.Contains(req.Query, "comment("):
			w.Write([]byte(`{"data":{"comment":null}}`))
		case lookupStatus == http.StatusNotFound:
			w.Write([]byte(`{"data":{"issue":null}}`))
		default:
			w.Write([]byte(`{"data":{"issue":` + issue + `}}`))
		}
	}))
	t.Cleanup(lin.Close)
	srv := newServer(lin.URL, func() time.Time { return hookNow })
	t.Cleanup(srv.Close)
	return srv
}

func TestLinearWebhookUnassign(t *testing.T) {
	ended := hookNow.Add(-time.Second).Format(time.RFC3339)
	issue := `{"id":"i1","identifier":"ORC-1","updatedAt":"` + ended + `","team":{"key":"ORC"},"history":{"nodes":[
	 {"createdAt":"` + ended + `","actor":{"id":"pm","email":"pm@x","name":"PM"},"fromDelegate":{"id":"bot"},"toDelegate":null},
	 {"createdAt":"` + hookNow.Add(-30*time.Second).Format(time.RFC3339) + `","actor":{"id":"pm","email":"pm@x","name":"PM"},"toDelegate":{"id":"bot"}}]}}`
	body := hookBody("Issue", "update", hookNow, `{"delegateId":"bot"}`)
	resp, err := hookFake(t, issue, 0).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))
	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].Kind != pluginv1.TrackerEvent_UNASSIGNED ||
		resp.GetEvents()[0].ExternalId != "unassign:i1:"+hookNow.Add(-time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
}

// Undelegated shortly after creation by its creator: Linear wrote no history,
// the payload's updatedFrom still names the bot.
func TestLinearWebhookUnassignWithoutHistory(t *testing.T) {
	ended := hookNow.Add(-time.Second).Format(time.RFC3339)
	issue := `{"id":"i1","identifier":"ORC-1","createdAt":"` + hookNow.Add(-time.Minute).Format(time.RFC3339) + `","updatedAt":"` + ended +
		`","creator":{"id":"pm","email":"pm@x","name":"PM"},"team":{"key":"ORC"},"delegate":null,"history":{"nodes":[]}}`
	body := hookBody("Issue", "update", hookNow, `{"delegateId":"bot"}`)

	resp, err := hookFake(t, issue, 0).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))

	if err != nil || len(resp.GetEvents()) != 1 {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
	if ev := resp.GetEvents()[0]; ev.Kind != pluginv1.TrackerEvent_UNASSIGNED || ev.Actor.GetEmail() != "pm@x" ||
		ev.ExternalId != "unassign:i1:"+hookNow.Add(-time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("ev=%v", ev)
	}
}

// updatedFrom naming someone else is no unassignment of the bot.
func TestLinearWebhookDelegateChangeFromOtherIsNoUnassign(t *testing.T) {
	issue := `{"id":"i1","identifier":"ORC-1","createdAt":"` + hookNow.Add(-time.Minute).Format(time.RFC3339) + `","updatedAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","creator":{"id":"pm","email":"pm@x","name":"PM"},"team":{"key":"ORC"},"delegate":null,"history":{"nodes":[]}}`
	body := hookBody("Issue", "update", hookNow, `{"delegateId":"other-agent"}`)

	resp, err := hookFake(t, issue, 0).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))

	if err != nil || len(resp.GetEvents()) != 0 {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
}

func TestLinearWebhookSkipsUnassignByBot(t *testing.T) {
	ended := hookNow.Add(-time.Second).Format(time.RFC3339)
	issue := `{"id":"i1","identifier":"ORC-1","updatedAt":"` + ended + `","team":{"key":"ORC"},"history":{"nodes":[
	 {"createdAt":"` + ended + `","actor":{"id":"bot","name":"orchivio"},"fromDelegate":{"id":"bot"},"toDelegate":null},
	 {"createdAt":"` + hookNow.Add(-30*time.Second).Format(time.RFC3339) + `","actor":{"id":"pm","email":"pm@x","name":"PM"},"toDelegate":{"id":"bot"}}]}}`
	body := hookBody("Issue", "update", hookNow, `{"delegateId":"bot"}`)

	resp, err := hookFake(t, issue, 0).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))

	if err != nil || len(resp.GetEvents()) != 0 {
		t.Fatalf("bot handing the issue back: resp=%v err=%v; want no event", resp, err)
	}
}

func TestLinearWebhookGoneEntityIsEmpty(t *testing.T) {
	srv := hookFake(t, "", http.StatusNotFound)
	for _, body := range []string{hookBody("Comment", "create", hookNow, `{}`), hookBody("Issue", "create", hookNow, `{}`)} {
		resp, err := srv.HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))
		if err != nil || len(resp.GetEvents()) != 0 {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
	}
}

func TestLinearWebhookOtherOrganizationIsEmpty(t *testing.T) {
	body := strings.Replace(hookBody("Comment", "create", hookNow, `{}`), `"org-1"`, `"org-2"`, 1)
	resp, err := hookServer(t).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))
	if err != nil || len(resp.GetEvents()) != 0 || resp.GetExternalId() != "org-1" {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
}

func TestLinearWebhookIgnoresUnrelatedIssueUpdate(t *testing.T) {
	body := hookBody("Issue", "update", hookNow, `{"title":"old"}`)
	resp, err := hookServer(t).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))
	if err != nil || len(resp.GetEvents()) != 0 {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
}

func TestPollIntervalOverride(t *testing.T) {
	var polls atomic.Int32
	lin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Query string }
		json.NewDecoder(r.Body).Decode(&req)
		switch {
		case strings.Contains(req.Query, "viewer"):
			w.Write([]byte(`{"data":{"viewer":{"id":"bot"}}}`))
		case strings.Contains(req.Query, "issues("):
			w.Write([]byte(`{"data":{"issues":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}`))
		default:
			n := polls.Add(1)
			w.Write([]byte(`{"data":{"comments":{"nodes":[{"id":"c` + strconv.Itoa(int(n)) + `","body":"hi","createdAt":"2026-01-01T12:01:00Z","user":{"id":"u1"},"issue":{"identifier":"ORC-1","team":{"key":"ORC"}}}],"pageInfo":{"hasNextPage":false}}}}`))
		}
	}))
	defer lin.Close()
	// default interval is one hour: a second event within the timeout needs the 1 s override
	srv := newServer(lin.URL, func() time.Time { return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC) })
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st := &recvStream{ctx: ctx, got: make(chan *pluginv1.TrackerEvent, 2)}
	go srv.StreamEvents(&pluginv1.StreamEventsRequest{ProjectKeys: []string{"ORC"}, Credential: cred("at-1", "org-1"), PollIntervalSeconds: 1}, st)
	for _, want := range []string{"comment:c1", "comment:c2"} {
		select {
		case ev := <-st.got:
			if ev.ExternalId != want {
				t.Fatalf("got %s, want %s", ev.ExternalId, want)
			}
		case <-ctx.Done():
			t.Fatalf("no %s before timeout", want)
		}
	}
}

func sign(secret, body string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(body))
	return hex.EncodeToString(m.Sum(nil))
}

// appRequest is an app-wide delivery: no request secret; credential only in step 2.
func appRequest(sig, body string, withCredential bool) *pluginv1.HandleWebhookRequest {
	req := &pluginv1.HandleWebhookRequest{Body: []byte(body), Headers: map[string]string{"linear-signature": sig}}
	if withCredential {
		req.Credential = cred("at-1", "org-1")
	}
	return req
}

func appServer(t *testing.T, issue string) *Server {
	srv := hookFake(t, issue, 0)
	srv.WebhookSecret = "appsec"
	return srv
}

func TestHandleWebhookAppStep1(t *testing.T) {
	calls := 0
	lin := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls++ }))
	defer lin.Close()
	srv := newServer(lin.URL, func() time.Time { return hookNow })
	srv.WebhookSecret = "appsec"
	body := hookBody("Comment", "create", hookNow, `{}`)

	resp, err := srv.HandleWebhook(context.Background(), appRequest(sign("appsec", body), body, false))

	if err != nil || resp.GetExternalId() != "org-1" || !resp.GetNeedsCredential() || len(resp.GetEvents()) != 0 || calls != 0 {
		t.Fatalf("resp=%v err=%v linear calls=%d", resp, err, calls)
	}
}

func TestHandleWebhookAppStep2(t *testing.T) {
	body := hookBody("Comment", "create", hookNow, `{}`)
	want, err := hookServer(t).HandleWebhook(context.Background(), hookRequest("whsec", sign("whsec", body), body))
	if err != nil || len(want.GetEvents()) != 1 {
		t.Fatalf("connection way: resp=%v err=%v", want, err)
	}
	srv := hookServer(t)
	srv.WebhookSecret = "appsec"

	got, err := srv.HandleWebhook(context.Background(), appRequest(sign("appsec", body), body, true))

	if err != nil || got.GetNeedsCredential() || len(got.GetEvents()) != 1 || got.GetEvents()[0].ExternalId != want.GetEvents()[0].ExternalId {
		t.Fatalf("got=%v want=%v err=%v", got, want, err)
	}
}

// The undelegation-without-history logic runs the same in step 2.
func TestHandleWebhookAppStep2UnassignWithoutHistory(t *testing.T) {
	issue := `{"id":"i1","identifier":"ORC-1","createdAt":"` + hookNow.Add(-time.Minute).Format(time.RFC3339) + `","updatedAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","creator":{"id":"pm","email":"pm@x","name":"PM"},"team":{"key":"ORC"},"delegate":null,"history":{"nodes":[]}}`
	body := hookBody("Issue", "update", hookNow, `{"delegateId":"bot"}`)

	resp, err := appServer(t, issue).HandleWebhook(context.Background(), appRequest(sign("appsec", body), body, true))

	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].Kind != pluginv1.TrackerEvent_UNASSIGNED {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
}

func TestHandleWebhookAppStep2DelegateChangeFromOtherIsNoUnassign(t *testing.T) {
	issue := `{"id":"i1","identifier":"ORC-1","createdAt":"` + hookNow.Add(-time.Minute).Format(time.RFC3339) + `","updatedAt":"` + hookNow.Add(-time.Second).Format(time.RFC3339) +
		`","creator":{"id":"pm","email":"pm@x","name":"PM"},"team":{"key":"ORC"},"delegate":null,"history":{"nodes":[]}}`
	body := hookBody("Issue", "update", hookNow, `{"delegateId":"other-agent"}`)

	resp, err := appServer(t, issue).HandleWebhook(context.Background(), appRequest(sign("appsec", body), body, true))

	if err != nil || len(resp.GetEvents()) != 0 {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
}

func TestHandleWebhookAppWrongSecret(t *testing.T) {
	body := hookBody("Comment", "create", hookNow, `{}`)
	for _, withCredential := range []bool{false, true} {
		_, err := appServer(t, hookIssue).HandleWebhook(context.Background(), appRequest(sign("other", body), body, withCredential))
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("credential=%v: err=%v; want Unauthenticated", withCredential, err)
		}
	}
}

func TestHandleWebhookAppNoSecretConfigured(t *testing.T) {
	body := hookBody("Comment", "create", hookNow, `{}`)

	_, err := hookServer(t).HandleWebhook(context.Background(), appRequest(sign("appsec", body), body, false))

	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err=%v; want FailedPrecondition", err)
	}
}

func TestHandleWebhookAppStaleTimestamp(t *testing.T) {
	body := hookBody("Comment", "create", hookNow.Add(-61*time.Second), `{}`)

	_, err := appServer(t, hookIssue).HandleWebhook(context.Background(), appRequest(sign("appsec", body), body, false))

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("err=%v; want Unauthenticated", err)
	}
}
