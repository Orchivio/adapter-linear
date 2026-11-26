//go:build conformance

package conformancefake

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orchivio/adapter-linear/internal/linear"
)

func TestConformanceFakeServesTicket(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)

	issue, err := linear.New(fake.URL, Token).Issue(context.Background(), Ticket)

	if err != nil || issue.Identifier != Ticket {
		t.Fatalf("Issue(%s) = %+v, %v", Ticket, issue, err)
	}
}

func TestConformanceFakeRejectsOtherToken(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)

	_, err := linear.New(fake.URL, "other").Issue(context.Background(), Ticket)

	if !errors.Is(err, linear.ErrUnauthenticated) {
		t.Fatalf("err = %v, want ErrUnauthenticated", err)
	}
}

func TestConformanceFakeServesTheSameCommentOnEveryPoll(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)
	client := linear.New(fake.URL, Token)
	since := time.Now()

	first, _, err1 := client.CommentsSince(context.Background(), []string{"ORC"}, since)
	second, _, err2 := client.CommentsSince(context.Background(), []string{"ORC"}, since)

	if err1 != nil || err2 != nil || len(first) != 1 || len(second) != 1 || first[0].ID != second[0].ID || !first[0].CreatedAt.Equal(second[0].CreatedAt) || !first[0].CreatedAt.After(since) {
		t.Fatalf("polls = %+v / %+v (%v, %v)", first, second, err1, err2)
	}
}
