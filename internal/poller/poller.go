// Package poller turns Linear state into normalized TrackerEvents.
package poller

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	pluginv1 "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"

	"github.com/orchivio/adapter-linear/internal/linear"
)

// overlap re-reads a small window so events with equal timestamps are not
// missed; the server dedups on (source, external_id).
const overlap = time.Second

// Poller owns the process-level cursors per (workspace, team key), shared by
// all event streams; the Linear client is passed per call. Cursors advance only after a whole batch was delivered (Run) or
// returned (Poll), so a failed send re-delivers on the next stream; concurrent
// streams may both deliver, the server dedups.
// ponytail: each stream polls Linear itself; share one poll loop + fan-out if many subscribers appear.
type Poller struct {
	now      func() time.Time
	interval time.Duration
	log      *slog.Logger

	mu      sync.Mutex
	cursors map[cursorKey]cursors
	// createdHeld holds issues whose assignment came from their creation (no
	// history entry). Linear folds the creator's changes shortly after creation
	// into the creation, so undelegating them may leave no history either.
	// ponytail: in memory, lost on restart; entries of issues never undelegated stay
	createdHeld map[string]bool
}

// cursorKey separates equal team keys of different workspaces.
type cursorKey struct{ org, team string }

type cursors struct{ assigned, comments time.Time }

// New creates a poller without cursors; a team key starts at now() when it
// is first requested for a workspace (no replay of old events).
func New(now func() time.Time, interval time.Duration) *Poller {
	return &Poller{now: now, interval: interval, log: slog.Default(), cursors: map[cursorKey]cursors{}, createdHeld: map[string]bool{}}
}

// Poll fetches new events for teams of workspace org and commits the cursors immediately.
func (p *Poller) Poll(ctx context.Context, c *linear.Client, org string, teams []string) ([]*pluginv1.TrackerEvent, error) {
	events, next, err := p.fetch(ctx, c, org, teams)
	if err != nil {
		return nil, err
	}
	p.commit(org, next)
	return events, nil
}

// ponytail: shared per-team cursors can hide events from a replacement stream while the
// orchestrator briefly overlaps old and new streams on a key change (send only buffers; a
// cancelled old stream may not have delivered what it committed). Upgrade: ack-based commit
// or the orchestrator draining the old stream before opening the new one.
func (p *Poller) commit(org string, next map[string]cursors) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for team, n := range next {
		key := cursorKey{org, team}
		cur := p.cursors[key]
		if n.assigned.After(cur.assigned) {
			cur.assigned = n.assigned
		}
		if n.comments.After(cur.comments) {
			cur.comments = n.comments
		}
		p.cursors[key] = cur
	}
}

// snapshot returns the cursors of org's teams, starting unseen teams at now().
func (p *Poller) snapshot(org string, teams []string) map[string]cursors {
	p.mu.Lock()
	defer p.mu.Unlock()
	snap := make(map[string]cursors, len(teams))
	for _, team := range teams {
		key := cursorKey{org, team}
		cur, ok := p.cursors[key]
		if !ok {
			now := p.now()
			cur = cursors{assigned: now, comments: now}
			p.cursors[key] = cur
		}
		snap[team] = cur
	}
	return snap
}

// earliest returns the minimum cursor pair over all teams.
func earliest(snap map[string]cursors) cursors {
	var minimum cursors
	first := true
	for _, cur := range snap {
		if first || cur.assigned.Before(minimum.assigned) {
			minimum.assigned = cur.assigned
		}
		if first || cur.comments.Before(minimum.comments) {
			minimum.comments = cur.comments
		}
		first = false
	}
	return minimum
}

// advance raises every requested team to the response's high-water mark: an
// untruncated response proves no older unseen events exist for any of them,
// so a quiet team cannot pin the query window.
func advance(since map[string]cursors, high cursors, assignedTruncated, commentsTruncated bool) map[string]cursors {
	next := make(map[string]cursors, len(since))
	for team, cur := range since {
		if !assignedTruncated && high.assigned.After(cur.assigned) {
			cur.assigned = high.assigned
		}
		if !commentsTruncated && high.comments.After(cur.comments) {
			cur.comments = high.comments
		}
		next[team] = cur
	}
	return next
}

// fetch queries from the earliest cursor of teams and keeps only events after
// their own team's cursor (minus overlap). It returns the candidate cursors
// without committing them.
func (p *Poller) fetch(ctx context.Context, c *linear.Client, org string, teams []string) ([]*pluginv1.TrackerEvent, map[string]cursors, error) {
	viewer, err := c.Viewer(ctx)
	if err != nil {
		return nil, nil, err
	}
	since := p.snapshot(org, teams)
	from := earliest(since)

	assigned, assignedTruncated, err := c.AssignedSince(ctx, teams, from.assigned.Add(-overlap))
	if err != nil {
		return nil, nil, err
	}
	comments, commentsTruncated, err := c.CommentsSince(ctx, teams, from.comments.Add(-overlap))
	if err != nil {
		return nil, nil, err
	}

	// ponytail: unverified against live Linear, so isolated: a failure is logged and skipped. It does not
	// move cursors, so an unassignment missed while it fails is lost to polling (webhooks still carry it).
	subscribed, subscribedTruncated, err := c.SubscribedSince(ctx, teams, from.assigned.Add(-overlap))
	if err != nil {
		p.log.Warn("unassign lookup failed", "organization", org, "err", err)
	}
	if subscribedTruncated {
		// the cursor follows assignments, so older unassignments may be missed
		p.log.Warn("unassign lookup page cap reached, older unassignments skipped", "organization", org)
	}

	// Filter against the unchanged snapshot: Linear returns newest first.
	var events []*pluginv1.TrackerEvent
	var high cursors // newest timestamps seen across all teams
	for _, a := range assigned {
		if a.UpdatedAt.After(high.assigned) {
			high.assigned = a.UpdatedAt
		}
		cur, ok := since[a.Team.Key]
		if !ok {
			continue
		}
		if ev := AssignmentEvent(a, viewer, cur.assigned.Add(-overlap)); ev != nil {
			if !hasViewerEntry(a, viewer) {
				p.setCreatedHeld(a.IssueID, true)
			}
			events = append(events, ev)
		} else {
			p.log.Debug("no new assignment entry, skipping", "issue", a.Identifier)
		}
	}
	for _, a := range subscribed {
		cur, ok := since[a.Team.Key]
		if !ok {
			continue
		}
		// still-held issues come through the assignment query
		ev := AssignmentEvent(a, viewer, cur.assigned.Add(-overlap))
		if ev == nil {
			ev = p.foldedUnassign(a, viewer, cur.assigned.Add(-overlap))
		}
		if ev != nil && ev.Kind == pluginv1.TrackerEvent_UNASSIGNED {
			p.setCreatedHeld(a.IssueID, false)
			events = append(events, ev)
		}
	}
	for _, cm := range comments {
		if cm.CreatedAt.After(high.comments) {
			high.comments = cm.CreatedAt
		}
		cur, ok := since[cm.Issue.Team.Key]
		if !ok || !cm.CreatedAt.After(cur.comments.Add(-overlap)) {
			continue
		}
		if ev := CommentEvent(cm, viewer); ev != nil {
			events = append(events, ev)
		}
	}
	if assignedTruncated || commentsTruncated {
		// ponytail: >500 events per poll re-fetches the same window; raise cap or switch to ascending order
		p.log.Warn("page cap reached, cursor not advanced", "organization", org, "assignments", assignedTruncated, "comments", commentsTruncated)
	}
	return events, advance(since, high, assignedTruncated, commentsTruncated), nil
}

// CommentEvent builds the event for a comment; nil for bot comments and our own (no loops).
func CommentEvent(cm linear.Comment, viewer linear.Viewer) *pluginv1.TrackerEvent {
	if cm.User == nil || cm.User.ID == viewer.ID {
		return nil
	}
	return &pluginv1.TrackerEvent{
		ExternalId: "comment:" + cm.ID,
		Kind:       pluginv1.TrackerEvent_COMMENTED,
		TicketRef:  cm.Issue.Identifier,
		ProjectKey: cm.Issue.Team.Key,
		// Username is the Linear handle (displayName) and may be empty; the role identity follows it.
		Actor:       actor(cm.User),
		Body:        cm.Body,
		MentionsBot: mentions(cm.Body, viewer),
	}
}

// AssignmentEvent builds the event for the newest history entry after since that
// assigns or delegates the issue to the viewer (ASSIGNED) or takes it away
// (UNASSIGNED). An entry not newer than since is ignored: an issue updated for
// other reasons must not re-emit an old assignment. UNASSIGNED needs the issue to
// be neither assigned nor delegated to the viewer anymore, and an actor other than the viewer.
func AssignmentEvent(a linear.Assignment, viewer linear.Viewer, since time.Time) *pluginv1.TrackerEvent {
	var best *linear.HistoryEntry
	unassign := false
	for i := range a.History.Nodes {
		h := &a.History.Nodes[i]
		to, from := toViewer(h, viewer), fromViewer(h, viewer)
		if (to || from) && h.CreatedAt.After(since) && (best == nil || h.CreatedAt.After(best.CreatedAt)) {
			best, unassign = h, !to
		}
	}
	if best == nil && a.CreatedAt.After(since) && heldByViewer(a, viewer) {
		// Linear writes no history entry when an issue is created already
		// assigned or delegated; the creator is the assigning actor.
		best = &linear.HistoryEntry{CreatedAt: a.CreatedAt, Actor: a.Creator}
	}
	// The app user handing an issue back (or still holding it) is no unassignment.
	if best == nil || best.Actor == nil || (unassign && (heldByViewer(a, viewer) || best.Actor.ID == viewer.ID)) {
		return nil
	}
	kind, prefix := pluginv1.TrackerEvent_ASSIGNED, "assign"
	if unassign {
		kind, prefix = pluginv1.TrackerEvent_UNASSIGNED, "unassign"
	}
	return &pluginv1.TrackerEvent{
		ExternalId: fmt.Sprintf("%s:%s:%s", prefix, a.IssueID, best.CreatedAt.UTC().Format(time.RFC3339Nano)),
		Kind:       kind,
		TicketRef:  a.Identifier,
		ProjectKey: a.Team.Key,
		// Username is the Linear handle (displayName) and may be empty; the role identity follows it.
		Actor: actor(best.Actor),
	}
}

// foldedUnassign is the UNASSIGNED for an issue that was created held by the
// viewer and is no longer held, without any history entry for either: Linear
// folded both into the creation.
func (p *Poller) foldedUnassign(a linear.Assignment, viewer linear.Viewer, since time.Time) *pluginv1.TrackerEvent {
	p.mu.Lock()
	held := p.createdHeld[a.IssueID]
	p.mu.Unlock()
	if !held || !a.UpdatedAt.After(since) {
		return nil
	}
	return UnassignWithoutHistory(a, viewer)
}

// UnassignWithoutHistory is the UNASSIGNED for an issue the viewer held and no
// longer holds, when Linear wrote no history entry for it. That only happens
// for the creator's own changes shortly after creation, so the creator is the
// acting user. nil when the issue is still held, has a history entry (that path
// is AssignmentEvent's) or the viewer created it.
func UnassignWithoutHistory(a linear.Assignment, viewer linear.Viewer) *pluginv1.TrackerEvent {
	if heldByViewer(a, viewer) || hasViewerEntry(a, viewer) || a.Creator == nil || a.Creator.ID == viewer.ID {
		return nil
	}
	return &pluginv1.TrackerEvent{
		ExternalId: fmt.Sprintf("unassign:%s:%s", a.IssueID, a.UpdatedAt.UTC().Format(time.RFC3339Nano)),
		Kind:       pluginv1.TrackerEvent_UNASSIGNED,
		TicketRef:  a.Identifier,
		ProjectKey: a.Team.Key,
		Actor:      actor(a.Creator),
	}
}

func (p *Poller) setCreatedHeld(issueID string, held bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if held {
		p.createdHeld[issueID] = true
	} else {
		delete(p.createdHeld, issueID)
	}
}

// hasViewerEntry reports a history entry that assigns or delegates the issue
// to the viewer or takes it away.
func hasViewerEntry(a linear.Assignment, v linear.Viewer) bool {
	for i := range a.History.Nodes {
		if toViewer(&a.History.Nodes[i], v) || fromViewer(&a.History.Nodes[i], v) {
			return true
		}
	}
	return false
}

func actor(u *linear.User) *pluginv1.Actor {
	return &pluginv1.Actor{Id: u.ID, Email: u.Email, Name: u.Name, Username: u.DisplayName}
}

// toViewer reports an assignment or (for app users) a delegation to the viewer.
func toViewer(h *linear.HistoryEntry, v linear.Viewer) bool {
	return isViewer(h.ToAssignee, v) || isViewer(h.ToDelegate, v)
}

// fromViewer reports an assignment or delegation taken away from the viewer.
func fromViewer(h *linear.HistoryEntry, v linear.Viewer) bool {
	return isViewer(h.FromAssignee, v) || isViewer(h.FromDelegate, v)
}

func heldByViewer(a linear.Assignment, v linear.Viewer) bool {
	return isViewer(a.Assignee, v) || isViewer(a.Delegate, v)
}

func isViewer(r *linear.Ref, v linear.Viewer) bool { return r != nil && r.ID == v.ID }

// mentions reports an @displayName/@name token (case-insensitive, whole token)
// or a profile URL /profiles/<displayName> with the same token boundary.
func mentions(body string, v linear.Viewer) bool {
	lower := strings.ToLower(body)
	for _, name := range []string{v.DisplayName, v.Name} {
		if name != "" && hasToken(lower, "@"+strings.ToLower(name)) {
			return true
		}
	}
	return v.DisplayName != "" && hasToken(lower, "/profiles/"+strings.ToLower(v.DisplayName))
}

func hasToken(s, tok string) bool {
	for off := 0; ; {
		i := strings.Index(s[off:], tok)
		if i < 0 {
			return false
		}
		end := off + i + len(tok)
		if end == len(s) {
			return true
		}
		if r, _ := utf8.DecodeRuneInString(s[end:]); !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			return true
		}
		off += i + 1
	}
}

// Run polls teams of workspace org with c, sends, then waits for the interval or a nudge. Poll errors are
// logged and retried on the next tick; it returns on ctx cancel or send error.
// An interval > 0 overrides the poller's default for this stream.
func (p *Poller) Run(ctx context.Context, c *linear.Client, org string, teams []string, interval time.Duration, nudge <-chan struct{}, send func(*pluginv1.TrackerEvent) error) error {
	if interval <= 0 {
		interval = p.interval
	}
	for {
		events, next, err := p.fetch(ctx, c, org, teams)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			p.log.Warn("poll failed", "organization", org, "err", err)
		}
		for _, ev := range events {
			if err := send(ev); err != nil {
				return err
			}
		}
		p.commit(org, next)
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-nudge:
			timer.Stop()
		case <-timer.C:
		}
	}
}
